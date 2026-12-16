import asyncio
import base64
import json
import math
import os
import hashlib
import hmac
import html
import secrets
import re
import sqlite3
import shutil
import uuid
import unicodedata
from contextlib import asynccontextmanager, closing
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote_plus, urlsplit

import httpx
from cryptography.fernet import Fernet, InvalidToken
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, Response
from pydantic import BaseModel, Field

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
DB = DATA / "settings.sqlite3"
KEY = DATA / "secret.key"


def connect_db():
    DATA.mkdir(mode=0o700, parents=True, exist_ok=True)
    conn = sqlite3.connect(DB)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with closing(connect_db()) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS runs ("
            "id TEXT PRIMARY KEY, status TEXT, stage TEXT, keywords TEXT, expanded TEXT, "
            "results TEXT, error TEXT, updated TEXT DEFAULT CURRENT_TIMESTAMP, "
            "owner_id TEXT, platform TEXT DEFAULT 'bluesky', seed_limit INTEGER DEFAULT 3, "
            "final_limit INTEGER DEFAULT 10, queue_order INTEGER)"
        )
        conn.execute("CREATE TABLE IF NOT EXISTS sessions (id TEXT PRIMARY KEY, display_name TEXT NOT NULL, created TEXT DEFAULT CURRENT_TIMESTAMP, mode TEXT NOT NULL DEFAULT 'pending', account_id TEXT)")
        conn.execute("CREATE TABLE IF NOT EXISTS accounts (id TEXT PRIMARY KEY, username TEXT NOT NULL COLLATE NOCASE UNIQUE, salt TEXT NOT NULL, password_hash TEXT NOT NULL, created TEXT DEFAULT CURRENT_TIMESTAMP)")
        conn.execute("CREATE TABLE IF NOT EXISTS profile_preferences (profile_key TEXT PRIMARY KEY, preferences TEXT NOT NULL DEFAULT '{}')")
        conn.execute("CREATE TABLE IF NOT EXISTS user_bluesky_accounts (id TEXT PRIMARY KEY, account_id TEXT NOT NULL, label TEXT NOT NULL, handle TEXT NOT NULL, encrypted_password TEXT NOT NULL, created TEXT DEFAULT CURRENT_TIMESTAMP, UNIQUE(account_id,handle))")
        conn.execute("CREATE TABLE IF NOT EXISTS user_reddit_accounts (id TEXT PRIMARY KEY, account_id TEXT NOT NULL, label TEXT NOT NULL, username TEXT NOT NULL, encrypted_password TEXT NOT NULL, created TEXT DEFAULT CURRENT_TIMESTAMP, UNIQUE(account_id,username))")
        conn.execute("CREATE TABLE IF NOT EXISTS user_x_accounts (id TEXT PRIMARY KEY, account_id TEXT NOT NULL, label TEXT NOT NULL, username TEXT NOT NULL, encrypted_password TEXT NOT NULL, created TEXT DEFAULT CURRENT_TIMESTAMP, UNIQUE(account_id,username))")
        session_columns = {row[1] for row in conn.execute("PRAGMA table_info(sessions)")}
        if "mode" not in session_columns:
            conn.execute("ALTER TABLE sessions ADD COLUMN mode TEXT NOT NULL DEFAULT 'pending'")
        if "account_id" not in session_columns:
            conn.execute("ALTER TABLE sessions ADD COLUMN account_id TEXT")
        # Migrate older single-user databases without disturbing existing results.
        run_columns = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
        for name, declaration in (("owner_id", "TEXT"), ("platform", "TEXT DEFAULT 'bluesky'"), ("seed_limit", "INTEGER DEFAULT 3"), ("final_limit", "INTEGER DEFAULT 10"), ("queue_order", "INTEGER"), ("bsky_account_id", "TEXT"), ("reddit_account_id", "TEXT"), ("x_account_id", "TEXT"), ("comment_limit", "INTEGER DEFAULT 8")):
            if name not in run_columns:
                conn.execute(f"ALTER TABLE runs ADD COLUMN {name} {declaration}")
        conn.execute("CREATE TABLE IF NOT EXISTS seen_posts (item_id TEXT PRIMARY KEY, first_seen_run TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS geocode_cache (candidate TEXT PRIMARY KEY, country TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS map_place_centers (candidate TEXT PRIMARY KEY, point TEXT NOT NULL)")
        geocode_columns = {row[1] for row in conn.execute("PRAGMA table_info(geocode_cache)")}
        if "geography" not in geocode_columns:
            conn.execute("ALTER TABLE geocode_cache ADD COLUMN geography TEXT NOT NULL DEFAULT ''")
        conn.commit()
    try:
        os.chmod(DB, 0o600)
    except OSError:
        pass


def read_settings():
    with closing(connect_db()) as conn:
        return {r["key"]: r["value"] for r in conn.execute("SELECT key,value FROM settings")}


def write_setting(key, value):
    with closing(connect_db()) as conn:
        conn.execute(
            "INSERT INTO settings(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )
        conn.commit()


def update_run(run_id, **fields):
    if not fields:
        return
    assignments = ", ".join(f"{key}=?" for key in fields)
    values = list(fields.values()) + [run_id]
    with closing(connect_db()) as conn:
        conn.execute(f"UPDATE runs SET {assignments}, updated=CURRENT_TIMESTAMP WHERE id=?", values)
        conn.commit()


async def run_browser_step(run_id, owner_id, platform, step, operation):
    """Retry a failed browser step only after its owner interacts with the live page."""
    while True:
        try:
            return await operation()
        except Exception as exc:
            page = getattr(app.state, "live_page", None)
            if not page or page.is_closed() or not run_id:
                raise
            event = asyncio.Event()
            stoppage = {
                "run_id": run_id,
                "owner_id": owner_id,
                "platform": platform,
                "step": step,
                "message": f"{type(exc).__name__}: {str(exc)[:1200]}",
                "event": event,
                "decision": None,
            }
            app.state.live_stoppage = stoppage
            update_run(run_id, stage=f"Needs your input: {platform} · {step}", error=stoppage["message"])
            try:
                await asyncio.wait_for(event.wait(), timeout=600)
            except asyncio.TimeoutError as timeout_exc:
                if getattr(app.state, "live_stoppage", None) is stoppage:
                    app.state.live_stoppage = None
                raise RuntimeError(f"Timed out waiting for you to troubleshoot {platform} {step}.") from timeout_exc
            if getattr(app.state, "live_stoppage", None) is stoppage:
                app.state.live_stoppage = None
            if stoppage["decision"] != "retry":
                raise RuntimeError(f"Run stopped by the user while troubleshooting {platform} {step}.") from exc
            update_run(run_id, stage=f"Retrying: {platform} · {step}", error=None)


def read_run(run_id):
    with closing(connect_db()) as conn:
        row = conn.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Run not found.")
    result = dict(row)
    for key in ("keywords", "expanded", "results"):
        try:
            result[key] = json.loads(result[key]) if result[key] else []
        except ValueError:
            result[key] = []
    return result


class ModelSettings(BaseModel):
    base_url: str = Field(min_length=8, max_length=500)
    model: str = Field(min_length=1, max_length=200)
    api_key: str | None = Field(default=None, max_length=2000)


class BlueskySettings(BaseModel):
    handle: str = Field(min_length=3, max_length=200)
    app_password: str | None = Field(default=None, max_length=300)


class SessionName(BaseModel):
    display_name: str = Field(min_length=1, max_length=32)


class AuthCredentials(BaseModel):
    username: str = Field(min_length=3, max_length=32)
    password: str = Field(min_length=1, max_length=128)


class ProfilePreferences(BaseModel):
    seed_limit: int = Field(default=3, ge=1, le=10)
    final_limit: int = Field(default=10, ge=1, le=30)
    comment_limit: int = Field(default=8, ge=0, le=20)
    platform: str = Field(default="bluesky", max_length=20)
    bsky_account_id: str = Field(default="default", max_length=64)
    reddit_account_id: str = Field(default="default", max_length=64)
    x_account_id: str = Field(default="default", max_length=64)
    queue_name: str = Field(default="", max_length=32)


class UserBlueskyAccount(BaseModel):
    id: str | None = Field(default=None, max_length=64)
    label: str = Field(min_length=1, max_length=48)
    handle: str = Field(min_length=3, max_length=200)
    app_password: str | None = Field(default=None, max_length=300)


class RedditAccountSettings(BaseModel):
    username: str = Field(min_length=1, max_length=100)
    password: str | None = Field(default=None, max_length=300)


class UserRedditAccount(BaseModel):
    id: str | None = Field(default=None, max_length=64)
    label: str = Field(min_length=1, max_length=48)
    username: str = Field(min_length=1, max_length=100)
    password: str | None = Field(default=None, max_length=300)


class LiveControlRequest(BaseModel):
    run_id: str = Field(min_length=1, max_length=64)
    action: str = Field(min_length=1, max_length=16)
    x: int = Field(default=0, ge=0, le=4096)
    y: int = Field(default=0, ge=0, le=2160)
    text: str = Field(default="", max_length=500)
    key: str = Field(default="", max_length=24)


class XAccountSettings(BaseModel):
    username: str = Field(min_length=1, max_length=100)
    password: str | None = Field(default=None, max_length=300)


class UserXAccount(BaseModel):
    id: str | None = Field(default=None, max_length=64)
    label: str = Field(min_length=1, max_length=48)
    username: str = Field(min_length=1, max_length=100)
    password: str | None = Field(default=None, max_length=300)


def profile_key(mode, account_id, owner_id):
    return f"user:{account_id}" if mode == "user" and account_id else f"session:{owner_id}"


def read_profile_preferences(mode, account_id, owner_id):
    key = profile_key(mode, account_id, owner_id)
    with closing(connect_db()) as conn:
        row = conn.execute("SELECT preferences FROM profile_preferences WHERE profile_key=?", (key,)).fetchone()
    try:
        return json.loads(row["preferences"]) if row else {}
    except (ValueError, TypeError):
        return {}


def write_profile_preferences(mode, account_id, owner_id, values):
    key = profile_key(mode, account_id, owner_id)
    with closing(connect_db()) as conn:
        conn.execute("INSERT INTO profile_preferences(profile_key,preferences) VALUES(?,?) ON CONFLICT(profile_key) DO UPDATE SET preferences=excluded.preferences", (key, json.dumps(values)))
        conn.commit()


def session_digest(request: Request, *, create=False):
    token = request.cookies.get("geoff_session", "")
    if not token and create:
        token = secrets.token_urlsafe(32)
    if not token:
        raise HTTPException(status_code=401, detail="Session is not initialized. Refresh the page.")
    return token, hashlib.sha256(token.encode()).hexdigest()


def require_admin(request: Request):
    expected = os.environ.get("GEOFF_ADMIN_PASSWORD", "")
    supplied = request.headers.get("x-geoff-admin", "")
    if not expected:
        raise HTTPException(status_code=503, detail="Server admin access is not configured. Set GEOFF_ADMIN_PASSWORD on the server.")
    if not supplied or not hmac.compare_digest(supplied, expected):
        raise HTTPException(status_code=401, detail="Enter the server admin password to manage shared model and platform settings.")


def unique_session_name(conn, preferred=None, exclude_id=None):
    base = (preferred or "").strip()[:32]
    if base:
        collision = conn.execute("SELECT 1 FROM sessions WHERE lower(display_name)=lower(?) AND id<>COALESCE(?, '')", (base, exclude_id)).fetchone()
        if not collision:
            return base
    while True:
        name = f"Session-{secrets.randbelow(900000) + 100000}"
        collision = conn.execute("SELECT 1 FROM sessions WHERE lower(display_name)=lower(?) AND id<>COALESCE(?, '')", (name, exclude_id)).fetchone()
        if not collision:
            return name


def ensure_session(request: Request, *, allow_pending=False):
    token, owner_id = session_digest(request, create=True)
    with closing(connect_db()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT display_name,mode FROM sessions WHERE id=?", (owner_id,)).fetchone()
        if not row:
            name = unique_session_name(conn)
            conn.execute("INSERT INTO sessions(id,display_name,mode) VALUES(?,?, 'pending')", (owner_id, name))
            mode = "pending"
        else:
            name, mode = row["display_name"], row["mode"] or "pending"
            if name == "Guest " + token[:4].upper():
                name = unique_session_name(conn)
                conn.execute("UPDATE sessions SET display_name=? WHERE id=?", (name, owner_id))
        conn.commit()
    if mode == "pending" and not allow_pending:
        raise HTTPException(status_code=401, detail="Choose Guest or User to start a session.")
    return token, owner_id, name


def password_digest(password, salt):
    return hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, 310_000).hex()


def session_response(request, token, data):
    response = Response(content=json.dumps(data), media_type="application/json")
    secure = request.url.scheme == "https" or request.headers.get("x-forwarded-proto", "").lower() == "https"
    response.set_cookie("geoff_session", token, httponly=True, secure=secure, samesite="lax", max_age=60*60*24*180, path="/")
    return response


def create_pending_session():
    token = secrets.token_urlsafe(32)
    owner_id = hashlib.sha256(token.encode()).hexdigest()
    with closing(connect_db()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        name = unique_session_name(conn)
        conn.execute("INSERT INTO sessions(id,display_name,mode) VALUES(?,?, 'pending')", (owner_id, name))
        conn.commit()
    return token, name


def require_owned_run(run_id, owner_id):
    run = read_run(run_id)
    if run.get("owner_id") != owner_id:
        # Same response for nonexistent and other users' runs.
        raise HTTPException(status_code=404, detail="Run not found.")
    run.pop("owner_id", None)
    return run


class HeatmapRequest(BaseModel):
    locations: list[str] = Field(min_length=1, max_length=100)
    run_id: str | None = Field(default=None, max_length=64)


class RunRequest(BaseModel):
    keywords: str = Field(min_length=1, max_length=1200)
    platform: str = Field(default="bluesky", min_length=1, max_length=20)
    session_name: str | None = Field(default=None, max_length=32)
    seed_limit: int = Field(default=3, ge=1, le=10)
    final_limit: int = Field(default=10, ge=1, le=30)
    comment_limit: int = Field(default=8, ge=0, le=20)


@asynccontextmanager
async def lifespan(app):
    DATA.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not KEY.exists():
        fd = os.open(KEY, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write(Fernet.generate_key())
    app.state.cipher = Fernet(KEY.read_bytes())
    init_db()
    app.state.tasks = set()
    app.state.auth_failures = {}
    app.state.live_page = None
    app.state.live_stoppage = None
    app.state.current_owner = None
    app.state.current_run_id = None
    app.state.current_pipeline_task = None
    app.state.queue_wakeup = asyncio.Event()
    app.state.geocode_lock = asyncio.Lock()
    app.state.last_geocode = 0.0
    # Existing in-flight work from a previous process cannot be resumed safely.
    with closing(connect_db()) as conn:
        conn.execute("UPDATE runs SET status='queued', stage='Waiting in queue' WHERE status='running' AND owner_id IS NOT NULL")
        conn.execute("UPDATE runs SET status='error', stage='Stopped', error='Reopen the app and start this run again.' WHERE status IN ('queued','running') AND owner_id IS NULL")
        conn.commit()
    worker = asyncio.create_task(queue_worker())
    app.state.queue_worker = worker
    yield
    worker.cancel()
    try:
        await worker
    except asyncio.CancelledError:
        pass


app = FastAPI(title="GEOFF", lifespan=lifespan)


def model_config():
    s = read_settings()
    if not s.get("base_url") or not s.get("model"):
        raise HTTPException(status_code=409, detail="Set up the model in Settings first.")
    try:
        token = app.state.cipher.decrypt(s.get("api_key", "").encode()).decode() if s.get("api_key") else ""
    except InvalidToken:
        raise HTTPException(status_code=500, detail="Could not read the saved model token.")
    if "deepseek" not in s["model"].lower():
        raise HTTPException(status_code=409, detail="Set the model name to DeepSeek-V4.1-Flash in Settings.")
    return s["base_url"], s["model"], token


def chat_url(base):
    base = base.strip().rstrip("/")
    if not base.startswith(("https://", "http://")):
        raise HTTPException(status_code=422, detail="The model API address must start with http:// or https://.")
    if base.endswith("/chat/completions"):
        return base
    if base.endswith("/v1"):
        return base + "/chat/completions"
    return base + "/v1/chat/completions"


async def ask_model(messages, timeout=120):
    base, model, token = model_config()
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            response = await client.post(
                chat_url(base),
                headers=headers,
                json={"model": model, "messages": messages, "temperature": 0, "stream": False},
            )
    except httpx.RequestError as exc:
        raise RuntimeError(f"Could not reach ARC: {exc}") from exc
    if response.is_error:
        body = response.text[:1000]
        if token:
            body = body.replace(token, "[redacted]")
        raise RuntimeError(f"ARC returned HTTP {response.status_code}: {body}")
    try:
        content = response.json()["choices"][0]["message"]["content"]
        if isinstance(content, list):
            content = " ".join(x.get("text", "") for x in content if isinstance(x, dict))
        return str(content).strip()
    except (ValueError, KeyError, IndexError, TypeError) as exc:
        raise RuntimeError("ARC returned a response this app could not read.") from exc


def parse_json(text):
    try:
        return json.loads(text)
    except ValueError:
        match = re.search(r"\{.*\}", text, re.S)
        if match:
            try:
                return json.loads(match.group(0))
            except ValueError:
                pass
    return {}


def get_bsky_credentials(owner_id=None, user_account_id="default"):
    if owner_id and user_account_id and user_account_id != "default":
        with closing(connect_db()) as conn:
            session = conn.execute("SELECT account_id,mode FROM sessions WHERE id=?", (owner_id,)).fetchone()
            account = conn.execute("SELECT id,handle,encrypted_password FROM user_bluesky_accounts WHERE id=? AND account_id=?", (user_account_id, session["account_id"] if session and session["mode"] == "user" else "" )).fetchone()
        if not account:
            raise RuntimeError("The selected Bluesky account is not available for this user. Choose another account in Accounts.")
        encrypted = account["encrypted_password"]
        try:
            return account["handle"], app.state.cipher.decrypt(encrypted.encode()).decode()
        except InvalidToken as exc:
            raise RuntimeError("Could not read the encrypted password for this Bluesky account.") from exc
    s = read_settings()
    handle = s.get("bsky_handle", "")
    encrypted = s.get("bsky_password", "")
    if not handle or not encrypted:
        raise RuntimeError("Open the Bluesky tab and save your handle and app password.")
    try:
        password = app.state.cipher.decrypt(encrypted.encode()).decode()
    except InvalidToken as exc:
        raise RuntimeError("Could not read the saved Bluesky app password.") from exc
    return handle, password


def get_reddit_credentials(owner_id=None, account_id="default"):
    if account_id and account_id != "default":
        with closing(connect_db()) as conn:
            session = conn.execute("SELECT account_id,mode FROM sessions WHERE id=?", (owner_id,)).fetchone()
            row = conn.execute(
                "SELECT username,encrypted_password FROM user_reddit_accounts WHERE id=? AND account_id=?",
                (account_id, session["account_id"] if session and session["mode"] == "user" else ""),
            ).fetchone()
        if not row:
            raise RuntimeError("The selected Reddit account is not available for this user.")
        username, encrypted = row["username"], row["encrypted_password"]
    else:
        settings = read_settings()
        username, encrypted = settings.get("reddit_username", ""), settings.get("reddit_password", "")
    if not username or not encrypted:
        raise RuntimeError("Save or select a Reddit account in the Accounts tab first.")
    try:
        password = app.state.cipher.decrypt(encrypted.encode()).decode()
    except InvalidToken as exc:
        raise RuntimeError("Could not read the encrypted Reddit password.") from exc
    return username, password



def get_x_credentials(owner_id=None, account_id="default"):
    if account_id and account_id != "default":
        with closing(connect_db()) as conn:
            session = conn.execute("SELECT account_id,mode FROM sessions WHERE id=?", (owner_id,)).fetchone()
            row = conn.execute(
                "SELECT username,encrypted_password FROM user_x_accounts WHERE id=? AND account_id=?",
                (account_id, session["account_id"] if session and session["mode"] == "user" else ""),
            ).fetchone()
        if not row:
            raise RuntimeError("The selected X account is not available for this user.")
        username, encrypted = row["username"], row["encrypted_password"]
    else:
        settings = read_settings()
        username, encrypted = settings.get("x_username", ""), settings.get("x_password", "")
    if not username or not encrypted:
        raise RuntimeError("Save or select an X account in the Accounts tab first.")
    try:
        password = app.state.cipher.decrypt(encrypted.encode()).decode()
    except InvalidToken as exc:
        raise RuntimeError("Could not read the encrypted X password.") from exc
    return username, password



async def find_visible_bsky_input(page, kind):
    """Find a visible sign-in field using labels and accessible attributes."""
    candidates=[]
    fields=page.locator("input")
    for index in range(await fields.count()):
        field=fields.nth(index)
        try:
            if not await field.is_visible():
                continue
            attrs=await field.evaluate("el => ({type:el.type||'',name:el.name||'',id:el.id||'',placeholder:el.placeholder||'',aria:el.getAttribute('aria-label')||'',autocomplete:el.autocomplete||'',labels:[...(el.labels||[])].map(x=>x.innerText||x.textContent||'').join(' ')})")
        except Exception:
            continue
        searchable=" ".join(str(value) for value in attrs.values()).casefold()
        field_type=str(attrs.get("type","")).casefold()
        if kind=="password":
            if field_type=="password" or "current-password" in searchable or re.search(r"\bpassword\b",searchable):
                return field
            continue
        if field_type=="password" or field_type=="hidden":
            continue
        if re.search(r"\b(handle|username|user name|email|identifier|account)\b",searchable):
            candidates.append(field)
    if candidates:
        return candidates[0]
    if kind=="username":
        # Some Bluesky layouts omit labels. A single visible text input inside
        # the login dialog/form is a safe fallback; avoid site search fields.
        scoped=page.locator('[role="dialog"] input:not([type="password"]), form input:not([type="password"])')
        for index in range(await scoped.count()):
            field=scoped.nth(index)
            try:
                if await field.is_visible():
                    return field
            except Exception:
                pass
    return None


async def find_bsky_action(page, pattern):
    locators=(
        page.get_by_role("button",name=re.compile(pattern,re.I)),
        page.get_by_role("link",name=re.compile(pattern,re.I)),
        page.locator("button, [role=button], input[type=submit]"),
    )
    visited=set()
    for locator in locators:
        for index in range(await locator.count()):
            item=locator.nth(index)
            try:
                identity=await item.evaluate("el => el.outerHTML")
                if identity in visited:
                    continue
                visited.add(identity)
                if not await item.is_visible():
                    continue
                label=(await item.inner_text()).strip()
                attrs=await item.evaluate("el => [el.getAttribute('aria-label'),el.getAttribute('title'),el.getAttribute('value'),el.getAttribute('data-testid')].filter(Boolean).join(' ')")
                if re.search(pattern,label+" "+attrs,re.I):
                    return item
            except Exception:
                continue
    return None


async def bluesky_login_controls(page):
    try:
        return await page.locator("button,[role=button],input[type=submit]").evaluate_all(
            "els => els.filter(e=>!!(e.offsetWidth||e.offsetHeight)).map(e=>({tag:e.tagName,text:(e.innerText||'').trim().slice(0,80),aria:e.getAttribute('aria-label'),title:e.getAttribute('title'),value:e.value||'',type:e.type||''})).slice(0,30)"
        )
    except Exception as exc:
        return f"Could not inspect login controls: {exc}"



async def bsky_session_looks_authenticated(page, handle):
    """Recognize several signed-in Bluesky UI variants before opening login."""
    positive_selectors=(
        'button[aria-label="Add image"]',
        'button[aria-label*="create post" i]',
        'button[aria-label*="new post" i]',
        '[data-testid="composeTextArea"]',
        '[data-testid*="compose"] [contenteditable="true"]',
        '[aria-label*="open profile menu" i]',
        '[aria-label*="account menu" i]',
        'button[aria-label*="profile" i]',
        'button[aria-label*="notifications" i]',
    )
    for selector in positive_selectors:
        try:
            matches=page.locator(selector)
            for index in range(await matches.count()):
                if await matches.nth(index).is_visible():
                    return True
        except Exception:
            continue
    try:
        controls=await page.locator('button,[role="button"],a').evaluate_all(
            "els => els.filter(e=>!!(e.offsetWidth||e.offsetHeight)).map(e=>({text:(e.innerText||'').trim(),aria:e.getAttribute('aria-label')||'',href:e.getAttribute('href')||''}))"
        )
    except Exception:
        controls=[]
    labels=" ".join((item.get("text","")+" "+item.get("aria","")).casefold() for item in controls)
    if re.search(r"\b(log out|sign out)\b",labels):
        return True
    normalized=handle.strip().lstrip("@").casefold()
    if normalized:
        for item in controls:
            href=(item.get("href") or "").casefold()
            if "/profile/" in href and normalized in href:
                return True
    return False

async def login_bluesky(page, handle, password):
    """Use Bluesky's standard sign-in UI with resilient visible-field matching."""
    await page.goto("https://bsky.app", wait_until="domcontentloaded", timeout=45000)
    await page.wait_for_timeout(1400)
    username_box=None
    password_box=None
    for _ in range(10):
        if await bsky_session_looks_authenticated(page,handle):
            return
        username_box=await find_visible_bsky_input(page,"username")
        password_box=await find_visible_bsky_input(page,"password")
        if username_box is not None or password_box is not None:
            break
        await page.wait_for_timeout(450)

    if username_box is None and password_box is None:
        dialog=page.locator('[role="dialog"][aria-modal="true"]').last
        if await dialog.count() and await dialog.is_visible():
            try:
                dialog_text=(await dialog.inner_text()).casefold()
            except Exception:
                dialog_text=""
            if not re.search(r"sign.?in|log.?in|password|email|handle",dialog_text):
                close=dialog.locator('[aria-label*="close" i],[aria-label*="dismiss" i],button[title*="close" i]').first
                if await close.count() and await close.is_visible():
                    await close.click(timeout=3000)
                else:
                    await page.keyboard.press("Escape")
                await page.wait_for_timeout(350)
        sign_in=await find_bsky_action(page,r"\b(sign\s*in|log\s*in|login)\b")
        if sign_in is None:
            # No login prompt and no sign-in form usually means the session is
            # already active under a newer Bluesky layout. Continue to research.
            return
        await sign_in.click(timeout=7000)
        for _ in range(20):
            username_box=await find_visible_bsky_input(page,"username")
            password_box=await find_visible_bsky_input(page,"password")
            if username_box is not None or password_box is not None:
                break
            await page.wait_for_timeout(350)

    if username_box is None and password_box is None:
        try:
            body=(await page.locator("body").inner_text())[:700]
            inputs=await page.locator("input").evaluate_all("els => els.map(e=>({type:e.type,name:e.name,placeholder:e.placeholder,aria:e.getAttribute('aria-label'),autocomplete:e.autocomplete,visible:!!(e.offsetWidth||e.offsetHeight)}))")
            buttons=await page.locator("button,[role=button]").evaluate_all("els => els.map(e=>({text:(e.innerText||'').trim().slice(0,80),aria:e.getAttribute('aria-label')})).slice(0,40)")
        except Exception as diagnostic_error:
            body=f"Could not inspect page: {diagnostic_error}"
            inputs=buttons=[]
        raise RuntimeError(f"Bluesky sign-in fields were not found. Page: {page.url}. Inputs: {inputs}. Buttons: {buttons}. Page says: {body}")

    if username_box is not None:
        await username_box.fill(handle)
        password_box=await find_visible_bsky_input(page,"password")

    if password_box is None:
        next_button=await find_bsky_action(page,r"\b(next|continue|sign\s*in|log\s*in|login)\b")
        if next_button is not None:
            await next_button.click(timeout=7000)
        elif username_box is not None:
            await username_box.press("Enter")
        for _ in range(30):
            password_box=await find_visible_bsky_input(page,"password")
            if password_box is not None:
                break
            await page.wait_for_timeout(350)

    if password_box is None:
        body=(await page.locator("body").inner_text())[:700]
        raise RuntimeError(f"Bluesky did not show a recognizable password field. Page: {page.url}. Page says: {body}")

    await password_box.fill(password)
    submit=page.locator('button[type="submit"]').last
    if await submit.count() and await submit.is_visible():
        await submit.click(timeout=7000)
    else:
        button=await find_bsky_action(page,r"\b(sign\s*in|log\s*in|login|continue|next|submit|authorize|authenticate)\b")
        submitted=False
        if button is not None:
            try:
                await button.click(timeout=5000)
                submitted=True
            except Exception:
                pass
        if not submitted:
            # Standard keyboard form submission is the fallback when Bluesky
            # renders an unlabeled/custom submit control.
            try:
                await password_box.press("Enter")
                submitted=True
            except Exception:
                pass
        if not submitted:
            controls=await bluesky_login_controls(page)
            raise RuntimeError(f"Bluesky showed the password field but its form could not be submitted. Visible controls: {controls}")

    await page.wait_for_timeout(2600)
    if await find_visible_bsky_input(page,"password") is not None:
        body=(await page.locator("body").inner_text())[:700]
        controls=await bluesky_login_controls(page)
        raise RuntimeError(f"Bluesky kept the sign-in form open after submission. Check the saved handle and app password. Visible controls: {controls}. Page says: {body}")

async def open_bsky(owner_id=None, user_account_id="default"):
    try:
        from playwright.async_api import async_playwright
        from playwright_stealth import Stealth
    except ImportError as exc:
        raise RuntimeError(
            "Playwright is not installed yet. In the app folder run: "
            ".venv/bin/pip install playwright playwright-stealth && .venv/bin/playwright install chromium"
        ) from exc

    handle, password = get_bsky_credentials(owner_id, user_account_id)
    stealth_context = Stealth().use_async(async_playwright())
    manager = stealth_context
    p = await manager.__aenter__()
    try:
        profile_key = hashlib.sha256(handle.casefold().encode()).hexdigest()[:20]
        profile_dir = DATA / "bluesky-profiles" / profile_key
        profile_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        context = await p.chromium.launch_persistent_context(
            user_data_dir=str(profile_dir),
            headless=True,
            viewport={"width": 1280, "height": 900},
        )
        page = context.pages[0] if context.pages else await context.new_page()
        app.state.live_page = page
        run_id = getattr(app.state, "current_run_id", None)
        owner = getattr(app.state, "current_owner", owner_id)
        await run_browser_step(run_id, owner, "Bluesky", "login or page loading", lambda: login_bluesky(page, handle, password))
        return manager, context, page
    except Exception:
        await manager.__aexit__(None, None, None)
        raise


async def smooth_preview_scroll(page, distance, steps=6, pause=0.09):
    """Scroll in small, steady increments so the live preview feels less abrupt."""
    steps=max(1,int(steps))
    delta=distance/steps
    for _ in range(steps):
        await page.mouse.wheel(0,delta)
        await asyncio.sleep(pause)


async def scrape_term(page, term, limit):
    await page.goto("https://bsky.app/search?q=" + quote_plus(term), wait_until="domcontentloaded", timeout=30000)
    try:
        await page.wait_for_selector('div[data-testid="postText"]', timeout=15000)
    except Exception:
        return []

    await smooth_preview_scroll(page,180,steps=3,pause=0.09)
    await asyncio.sleep(0.2)

    for _ in range(2):
        if await page.locator('div[data-testid="postText"]').count() >= limit:
            break
        await smooth_preview_scroll(page,700,steps=5,pause=0.1)
        await asyncio.sleep(0.35)

    raw = await page.locator('div[data-testid="postText"]').evaluate_all("""els => els.map(el => {
      let n=el;
      for(let i=0;i<8 && n;i++,n=n.parentElement) {
        const post=n.querySelector('a[href*="/post/"]');
        const profile=n.querySelector('a[href^="/profile/"]');
        if(post && profile) {
          const t=n.querySelector('time');
          const imgs=[...n.querySelectorAll('img')].map(x=>({url:x.src,alt:x.alt||''}))
            .filter(x=>x.url && !x.url.includes('avatar'));
          return {
            text:el.innerText.trim(),
            handle:(profile.getAttribute('href')||'').replace('/profile/','').split('/')[0],
            url:new URL(post.getAttribute('href'),location.origin).href,
            created_at:t ? (t.getAttribute('datetime')||t.innerText) : '',
            images:imgs.slice(0,3)
          };
        }
      }
      return {text:el.innerText.trim(),handle:'',url:'',created_at:'',images:[]};
    })""")

    out, seen = [], set()
    for item in raw:
        url = item.get("url", "")
        if not item.get("text") or not url or url in seen:
            continue
        seen.add(url)
        item["source_keyword"] = term
        out.append(item)
        if len(out) >= limit:
            break
    return out


async def scrape_bsky_comments(page, post_url, limit=8):
    await page.goto(post_url,wait_until="domcontentloaded",timeout=30000)
    await page.wait_for_timeout(900)
    return await page.locator('div[data-testid="postText"]').evaluate_all("""(els, args) => {
      const originalUrl=args.originalUrl,maxItems=args.maxItems;
      const seen=new Set(), replies=[];
      for(const el of els){
        let node=el;
        for(let depth=0;depth<8&&node;depth++,node=node.parentElement){
          const post=node.querySelector('a[href*="/post/"]');
          const profile=node.querySelector('a[href^="/profile/"]');
          if(!post||!profile)continue;
          const url=new URL(post.getAttribute('href'),location.origin).href;
          if(url===originalUrl||seen.has(url))break;
          const text=el.innerText.trim();
          if(text){seen.add(url);replies.push({author:(profile.getAttribute('href')||'').replace('/profile/','').split('/')[0],text:text.slice(0,800),url})}
          break;
        }
        if(replies.length>=maxItems)break;
      }
      return replies.slice(0,maxItems);
    }""",{"originalUrl":post_url,"maxItems":limit})


async def add_profile_info(page, posts, run_id=None, owner_id=None):
    cache = {}
    for post in posts:
        handle = post.get("handle", "")
        if not handle:
            post["bio"] = ""
            post["account_created"] = None
            post["account_age"] = "Unknown"
            continue
        if handle not in cache:
            async def read_bsky_profile():
                await page.goto("https://bsky.app/profile/" + handle, wait_until="domcontentloaded", timeout=20000)
                await asyncio.sleep(0.5)
                bio = ""
                for selector in ('div[data-testid="profileHeaderDescription"]', 'div[dir="auto"]'):
                    el = page.locator(selector).first
                    if await el.count():
                        bio = (await el.inner_text()).strip()
                        if bio:
                            break
                body = (await page.locator("body").inner_text())[:5000]
                joined = re.search(r"Joined\s+([A-Za-z]+\s+\d{4})", body, re.I)
                return {"bio": bio[:1000], "account_created": joined.group(1) if joined else None}
            cache[handle] = await run_browser_step(
                run_id, owner_id, "Bluesky", f"reading public author profile @{handle}", read_bsky_profile
            )
        post.update(cache[handle])
        post["account_age"] = "Unknown"
        if post.get("account_created"):
            try:
                created = datetime.strptime(post["account_created"], "%B %Y")
                years = (datetime.utcnow() - created).days // 365
                post["account_age"] = f"About {max(0, years)} years"
            except ValueError:
                pass
    return posts


async def collect_posts(terms, per_term, total_limit, owner_id=None, bsky_account_id="default", comment_limit=0):
    manager, context, page = await open_bsky(owner_id, bsky_account_id)
    try:
        found, by_url = [], {}
        for term in terms:
            if len(found) >= total_limit:
                break
            run_id = getattr(app.state, "current_run_id", None)
            owner = getattr(app.state, "current_owner", owner_id)
            items = await run_browser_step(run_id, owner, "Bluesky", f"searching {term}", lambda: scrape_term(page, term, per_term))
            for item in items:
                url = item.get("url", "")
                if not url:
                    continue
                if url in by_url:
                    queries = by_url[url].setdefault("queries", [])
                    if term not in queries:
                        queries.append(term)
                    continue
                item["queries"] = [term]
                by_url[url] = item
                found.append(item)
                if len(found) >= total_limit:
                    break
            await asyncio.sleep(1)
        run_id=getattr(app.state,"current_run_id",None)
        found=await add_profile_info(page,found,run_id,owner_id)
        if comment_limit:
            for index,post in enumerate(found,1):
                async def load_replies():
                    return await scrape_bsky_comments(page,post["url"],comment_limit)
                post["comments"]=await run_browser_step(run_id,owner_id,"Bluesky",f"reading replies for post {index} of {len(found)}",load_replies)
        return found
    finally:
        await context.close()
        await manager.__aexit__(None, None, None)


async def scrape_reddit_term(page, term, limit):
    """Search Reddit's rendered page and extract post cards from the DOM."""
    url = "https://www.reddit.com/search/?q=" + quote_plus(term) + "&type=posts"
    await page.goto(url, wait_until="domcontentloaded", timeout=45000)
    await page.wait_for_timeout(1400)
    await smooth_preview_scroll(page,180,steps=3,pause=0.09)
    locator = page.locator("shreddit-post")
    selector_name = "shreddit-post"
    for _ in range(5):
        if await locator.count() >= limit:
            break
        await smooth_preview_scroll(page,900,steps=6,pause=0.09)
        await page.wait_for_timeout(250)
    if await locator.count() == 0:
        selector_name = 'article,[data-testid="post-container"],[data-testid="search-post"]'
        locator = page.locator(selector_name)
    raw = await locator.evaluate_all("""els => els.map(el => {
      const attr=(name)=>el.getAttribute(name)||'';
      const link=el.querySelector('a[slot="full-post-link"],a[href*="/comments/"]');
      const titleNode=el.querySelector('[slot="title"],a[data-testid="post-title"],[data-testid="post-title"],h3');
      const bodyNode=el.querySelector('[slot="text-body"],[data-testid="post-content"],[data-testid="post-text"],.usertext-body');
      const authorLink=el.querySelector('a[href*="/user/"]');
      const time=el.querySelector('time');
      const title=attr('post-title')||(titleNode?.innerText||'').trim();
      const body=(bodyNode?.innerText||'').trim();
      let href=attr('permalink')||attr('url')||(link?.getAttribute('href')||'');
      if(href && href.startsWith('/'))href=new URL(href,location.origin).href;
      let author=attr('author');
      if(!author && authorLink)author=(authorLink.getAttribute('href')||'').split('/user/')[1]?.split('/')[0]||'';
      const images=[...el.querySelectorAll('img')].map(i=>({url:i.currentSrc||i.src,alt:i.alt||''}))
        .filter(i=>i.url && /^https?:/.test(i.url) && !/avatar|icon|emoji/i.test(i.url)).slice(0,4);
      const fallback=(el.innerText||'').trim();
      return {title,body,text:([title,body].filter(Boolean).join('\\n\\n')||fallback).slice(0,6000),url:href,author,
        subreddit:attr('subreddit-name'),created_at:time?.dateTime||attr('created-timestamp'),images};
    })""")
    items=[item for item in raw if item.get("url") and item.get("text")]
    if not items:
        # Reddit may render usable post links outside the card selectors above.
        # Use those visible links as a conservative fallback and retain the
        # enclosing card's rendered text where available.
        link_raw=await page.locator('a[href*="/comments/"]').evaluate_all("""links => links.map(a => {
          const card=a.closest('shreddit-post,article,[data-testid*="post"],[data-testid*="search"]')||a.parentElement?.parentElement;
          const title=(a.innerText||a.getAttribute('aria-label')||'').trim();
          const text=((card?.innerText||'').trim()||title).slice(0,6000);
          const author=(card?.getAttribute('author')||card?.querySelector('a[href*="/user/"]')?.getAttribute('href')||'').split('/user/')[1]?.split('/')[0]||'';
          const subreddit=card?.getAttribute('subreddit-name')||'';
          const time=card?.querySelector('time');
          const images=[...(card?.querySelectorAll('img')||[])].map(i=>({url:i.currentSrc||i.src,alt:i.alt||''}))
            .filter(i=>i.url && /^https?:/.test(i.url) && !/avatar|icon|emoji/i.test(i.url)).slice(0,4);
          return {title,body:'',text,url:new URL(a.href,location.origin).href,author,subreddit,created_at:time?.dateTime||'',images};
        })""")
        seen=set()
        for item in link_raw:
            if item.get("url") and item.get("text") and item["url"] not in seen:
                items.append(item)
                seen.add(item["url"])
        if items:
            selector_name += " + comments-link fallback"
    likely_cards=sum(1 for item in raw if item.get("title") or item.get("url"))
    page._geoff_reddit_extract={"selector":selector_name,"nodes":len(raw),"post_like_cards":likely_cards,"usable_posts":len(items)}
    return items[:limit]

async def reddit_profile_context(page, username):
    context = {"bio": "", "account_created": None, "account_age": "Unknown"}
    if not username or username == "[deleted]":
        return context
    try:
        await page.goto("https://www.reddit.com/user/" + quote_plus(username) + "/", wait_until="domcontentloaded", timeout=30000)
        await page.wait_for_timeout(500)
        context = await page.evaluate("""() => {
          const selectors=['[data-testid="profile-about"]','[data-testid="profile-description"]',
            '[slot="profile-description"]','shreddit-user-profile [slot="profile-about"]','shreddit-profile [slot="description"]'];
          let bio='';
          for(const selector of selectors){const e=document.querySelector(selector);if(e){bio=(e.innerText||e.textContent||'').trim();if(bio)break}}
          const profile=document.querySelector('shreddit-user-profile,shreddit-profile');
          const time=profile?.getAttribute('created-timestamp')||profile?.getAttribute('created-at')||'';
          return {bio:bio.slice(0,1200),created:time};
        }""")
        created = context.get("created")
        if created:
            try:
                from datetime import datetime
                parsed = datetime.fromisoformat(created.replace("Z", "+00:00"))
                context["account_created"] = parsed.isoformat()
                context["account_age"] = f"About {max(0, (datetime.now(timezone.utc)-parsed).days//365)} years"
            except ValueError:
                pass
    except Exception as exc:
        raise RuntimeError(await reddit_page_diagnostic(page, f"reading public author profile {username}", username, exc)) from exc
    context.pop("created", None)
    return context


def reddit_security_signal(body):
    lowered = (body or "").casefold()
    signals = (
        ("CAPTCHA or human verification", ("captcha", "verify you are human", "prove you're human", "human verification")),
        ("Reddit network/security block", ("blocked by network security", "blocked by our network security", "access denied", "request has been blocked")),
        ("Reddit rate limit or unusual traffic", ("unusual traffic", "too many requests", "rate limit", "temporarily blocked")),
        ("Reddit login required", ("log in to continue", "you must be logged in", "sign in to continue")),
    )
    for label, phrases in signals:
        if any(phrase in lowered for phrase in phrases):
            return label
    return ""


async def reddit_page_diagnostic(page, phase, username=None, cause=None):
    """Return a compact, credential-safe description of the current Reddit page."""
    try:
        url = page.url or "(no page URL)"
    except Exception:
        url = "(page URL unavailable)"
    try:
        parts = urlsplit(url)
        safe_url = f"{parts.scheme}://{parts.netloc}{parts.path}" if parts.netloc else parts.path
    except Exception:
        safe_url = "(page URL unavailable)"
    try:
        title = (await page.title())[:160]
    except Exception:
        title = "(title unavailable)"
    try:
        body = (await page.locator("body").inner_text(timeout=2500))[:600]
    except Exception:
        body = ""
    signal = reddit_security_signal(body)
    if username:
        body = re.sub(re.escape(username), "[account]", body, flags=re.I)
        safe_url = re.sub(re.escape(username), "[account]", safe_url, flags=re.I)
        title = re.sub(re.escape(username), "[account]", title, flags=re.I)
    body = re.sub(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", "[email]", body)
    body = " ".join(body.split())
    events = getattr(page, "_geoff_reddit_net_events", [])[-5:]
    if username:
        events = [re.sub(re.escape(username), "[account]", event, flags=re.I) for event in events]
    lines = [f"Reddit {phase} diagnostic", f"Page: {safe_url}", f"Title: {title or '(empty)'}"]
    if signal:
        lines.append(f"Page signal: {signal}")
    if cause:
        lines.append(f"Playwright error: {type(cause).__name__}: {str(cause)[:240]}")
    if events:
        lines.append("Recent network events: " + "; ".join(events))
    extraction = getattr(page, "_geoff_reddit_extract", None)
    if extraction:
        lines.append("Post extraction: " + json.dumps(extraction, ensure_ascii=False))
    if body and (signal or cause):
        lines.append("Visible page text sample: " + body[:320])
    lines.append("GEOFF does not bypass Reddit network restrictions or verification challenges.")
    return "\n".join(lines)


async def login_reddit(page, username, password):
    """Use Reddit's normal login page; stop if Reddit requires extra verification."""
    await page.goto("https://www.reddit.com/", wait_until="domcontentloaded", timeout=45000)
    await page.wait_for_timeout(900)
    body=(await page.locator("body").inner_text())[:1600]
    if reddit_security_signal(body):
        raise RuntimeError(await reddit_page_diagnostic(page, "login check", username))
    user_link = page.locator('a[href*="/user/' + username.replace('"','') + '"]')
    if await user_link.count():
        return
    await page.goto("https://www.reddit.com/login/", wait_until="domcontentloaded", timeout=45000)
    await page.wait_for_timeout(800)
    user = page.locator('input[name="username"],input[autocomplete="username"],input[placeholder*="username" i]').first
    secret = page.locator('input[name="password"],input[type="password"]').first
    if not await user.count() or not await secret.count():
        body=(await page.locator("body").inner_text())[:1200].casefold()
        if reddit_security_signal(body):
            raise RuntimeError(await reddit_page_diagnostic(page, "opening login form", username))
        login_button=page.get_by_role("button",name=re.compile("log in|login",re.I)).first
        if await login_button.count():
            await login_button.click(timeout=5000)
            await page.wait_for_timeout(700)
        user=page.locator('input[name="username"],input[autocomplete="username"],input[placeholder*="username" i]').first
        secret=page.locator('input[name="password"],input[type="password"]').first
    if not await user.count() or not await secret.count():
        raise RuntimeError("Could not find Reddit's standard login fields. Its page layout may have changed.")
    await user.fill(username)
    await secret.fill(password)
    submit=page.locator('button[type="submit"]').last
    if not await submit.count():
        submit=page.get_by_role("button",name=re.compile("log in|login",re.I)).last
    if not await submit.count():
        raise RuntimeError("Reddit's login form has no submit button.")
    await submit.click(timeout=10000)
    await page.wait_for_timeout(3000)
    body=(await page.locator("body").inner_text())[:1600].casefold()
    if reddit_security_signal(body):
        raise RuntimeError(await reddit_page_diagnostic(page, "after submitting login", username))
    if await page.locator('input[type="password"]').count():
        raise RuntimeError(await reddit_page_diagnostic(page, "after submitting login", username))


async def scrape_reddit_comments(page, post_url, limit=8):
    if not post_url.startswith("https://www.reddit.com/"):
        return []
    await page.goto(post_url, wait_until="domcontentloaded", timeout=45000)
    await page.wait_for_timeout(1000)
    await smooth_preview_scroll(page,140,steps=2,pause=0.09)
    body=(await page.locator("body").inner_text())[:1600]
    if reddit_security_signal(body):
        raise RuntimeError(await reddit_page_diagnostic(page, "loading post comments"))
    locator=page.locator("shreddit-comment")
    for _ in range(3):
        if await locator.count() >= limit:
            break
        await smooth_preview_scroll(page,800,steps=5,pause=0.09)
        await page.wait_for_timeout(200)
    return await locator.evaluate_all(r"""(els, maxItems) => els.map(el => {
      const body=el.querySelector('[slot="comment"],[data-testid="comment"]');
      const text=(body?.innerText||el.innerText||'').trim();
      return {author:el.getAttribute('author')||'',text:text.slice(0,800),score:el.getAttribute('score')||''};
    }).filter(x => x.text && !/^\[deleted\]$/i.test(x.text)).slice(0,maxItems)""", limit)


async def collect_reddit_posts(terms, per_term, total_limit, owner_id=None, reddit_account_id="default", comment_limit=8):
    """Search Reddit's rendered pages with Playwright, including public comments."""
    try:
        from playwright.async_api import async_playwright
        from playwright_stealth import Stealth
    except ImportError as exc:
        raise RuntimeError("Reddit browsing needs Playwright and playwright-stealth installed in GEOFF's virtual environment.") from exc
    username,password=get_reddit_credentials(owner_id,reddit_account_id)
    manager=await async_playwright().start()
    context=None
    try:
        profile_key=hashlib.sha256(username.casefold().encode()).hexdigest()[:20]
        profile_dir=DATA/"reddit-profiles"/profile_key
        profile_dir.mkdir(mode=0o700,parents=True,exist_ok=True)
        context=await manager.chromium.launch_persistent_context(
            user_data_dir=str(profile_dir),headless=False,
            viewport={"width":1280,"height":800},args=["--no-sandbox"])
        await Stealth().apply_stealth_async(context)
        page=context.pages[0] if context.pages else await context.new_page()
        page._geoff_reddit_net_events = []
        def record_response(response):
            try:
                if response.status >= 400 or response.request.resource_type == "document":
                    parts=urlsplit(response.url)
                    page._geoff_reddit_net_events.append(f"HTTP {response.status} {parts.netloc}{parts.path[:100]}")
                    page._geoff_reddit_net_events=page._geoff_reddit_net_events[-8:]
            except Exception:
                pass
        def record_failed_request(request):
            try:
                parts=urlsplit(request.url)
                page._geoff_reddit_net_events.append(f"Request failed {parts.netloc}{parts.path[:100]}")
                page._geoff_reddit_net_events=page._geoff_reddit_net_events[-8:]
            except Exception:
                pass
        page.on("response", record_response)
        page.on("requestfailed", record_failed_request)
        app.state.live_page=page
        run_id=getattr(app.state,"current_run_id",None)
        if run_id:
            update_run(run_id,stage="Reddit: signing in and opening search")
        async def reddit_login_step():
            try:
                return await login_reddit(page, username, password)
            except Exception as exc:
                raise RuntimeError(await reddit_page_diagnostic(page, "login", username, exc)) from exc
        await run_browser_step(run_id, owner_id, "Reddit", "login or verification", reddit_login_step)
        found,by_url=[],{}
        for term_index,term in enumerate(terms,1):
            if len(found)>=total_limit:
                break
            if run_id:
                update_run(run_id,stage=f"Reddit: searching keyword {term_index} of {len(terms)}")
            async def reddit_search_step():
                try:
                    return await scrape_reddit_term(page, term, per_term)
                except Exception as exc:
                    raise RuntimeError(await reddit_page_diagnostic(page, f"searching keyword {term_index} of {len(terms)}", username, exc)) from exc
            items = await run_browser_step(run_id, owner_id, "Reddit", f"searching keyword {term_index} of {len(terms)}", reddit_search_step)
            body=(await page.locator("body").inner_text())[:1600]
            if reddit_security_signal(body):
                raise RuntimeError(await reddit_page_diagnostic(page,f"searching keyword {term_index} of {len(terms)}",username))
            extraction=getattr(page,"_geoff_reddit_extract",{})
            if not items and extraction.get("post_like_cards",0):
                raise RuntimeError(await reddit_page_diagnostic(
                    page,
                    f"searching keyword {term_index} of {len(terms)}; visible post cards could not be parsed",
                    username,
                    RuntimeError("Reddit displayed post-like cards, but none had both a usable permalink and text. The page layout or card fields may have changed."),
                ))
            for item in items:
                url=item["url"]
                if url in by_url:
                    if term not in by_url[url]["queries"]:
                        by_url[url]["queries"].append(term)
                    continue
                item.update({"platform":"reddit","handle":item.pop("author") or "[deleted]",
                    "bio":"","account_created":None,"account_age":"Unknown",
                    "source_keyword":term,"queries":[term],"comments":[]})
                if item.get("created_at") and str(item["created_at"]).isdigit():
                    try:item["created_at"]=datetime.fromtimestamp(int(item["created_at"]),tz=timezone.utc).isoformat()
                    except (ValueError,OSError):pass
                by_url[url]=item
                found.append(item)
                if len(found)>=total_limit:break
            await asyncio.sleep(0.7)
        profiles={}
        for post_index,post in enumerate(found,1):
            if run_id:
                update_run(run_id,stage=f"Reddit: reading public author profile {post_index} of {len(found)}")
            author=post.get("handle","")
            if author not in profiles:
                async def reddit_profile_step():
                    return await reddit_profile_context(page, author)
                profiles[author] = await run_browser_step(run_id, owner_id, "Reddit", f"reading public author profile {post_index}", reddit_profile_step)
                await asyncio.sleep(0.4)
            post.update(profiles[author])
        for post_index,post in enumerate(found,1):
            if run_id:
                update_run(run_id,stage=f"Reddit: reading comments {post_index} of {len(found)}")
            async def reddit_comments_step():
                try:
                    return await scrape_reddit_comments(page, post["url"], comment_limit)
                except Exception as exc:
                    raise RuntimeError(await reddit_page_diagnostic(page, "loading post comments", username, exc)) from exc
            post["comments"] = await run_browser_step(run_id, owner_id, "Reddit", f"loading comments for post {post_index}", reddit_comments_step) if comment_limit else []
            await asyncio.sleep(0.4)
        return found
    finally:
        app.state.live_page=None
        if context:
            try:await context.close()
            except Exception:pass
        await manager.stop()

async def x_logged_in(page):
    for selector in ('[data-testid="SideNav_AccountSwitcher_Button"]', '[data-testid="SideNav_NewTweet_Button"]'):
        try:
            if await page.locator(selector).count():
                return True
        except Exception:
            pass
    return False


async def x_security_signal(page):
    try:
        if await page.locator('article[data-testid="tweet"]').count():
            return ""
    except Exception:
        pass
    body = ""
    try:
        body = (await page.locator("body").inner_text(timeout=2500))[:1500]
    except Exception:
        pass
    if re.search(r"captcha|blocked by network security|unusual activity|unusual traffic|automated behavior|security challenge|temporarily limited|verify that you are human", body, re.I):
        return "X is restricting this browser session or asking for additional verification. GEOFF stops here and does not bypass challenges."
    if re.search(r"/i/flow/login|/login", page.url, re.I) and not await x_logged_in(page):
        return "X redirected this browser to sign-in. Check the selected account and its login state."
    return ""


async def x_page_diagnostic(page, phase, username=None, cause=None):
    try:
        title = await page.title()
    except Exception:
        title = "(empty)"
    try:
        body = (await page.locator("body").inner_text(timeout=2500))[:700]
    except Exception:
        body = "(page text unavailable)"
    events = getattr(page, "_geoff_x_net_events", [])[-6:]
    error = f" {type(cause).__name__}: {str(cause)[:300]}" if cause else ""
    return (f"X {phase} diagnostic. Page: {page.url}. Title: {title}. Visible text: {body}. "
            f"Recent network events: {'; '.join(events) if events else '(none captured)'}{error}. "
            "GEOFF does not bypass X access restrictions or verification challenges.")


async def login_x(page, username, password):
    await page.goto("https://x.com/home", wait_until="domcontentloaded", timeout=45000)
    await page.wait_for_timeout(1400)
    if await x_logged_in(page):
        return
    signal = await x_security_signal(page)
    if "restricting" in signal:
        raise RuntimeError(signal)
    await page.goto("https://x.com/i/flow/login", wait_until="domcontentloaded", timeout=45000)
    await page.wait_for_timeout(900)
    username_box = page.locator('input[autocomplete="username"], input[name="text"], input[autocapitalize="none"]').first
    password_box = page.locator('input[name="password"], input[type="password"]').first
    try:
        if await username_box.count() and await username_box.is_visible():
            await username_box.fill(username)
            action = page.get_by_role("button", name=re.compile(r"next|continue", re.I)).last
            if await action.count() and await action.is_visible():
                await action.click()
            else:
                await username_box.press("Enter")
            for _ in range(24):
                if await password_box.count() and await password_box.is_visible():
                    break
                await page.wait_for_timeout(500)
        if await password_box.count() and await password_box.is_visible():
            await password_box.fill(password)
            action = page.get_by_role("button", name=re.compile(r"log in|sign in", re.I)).last
            if await action.count() and await action.is_visible():
                await action.click()
            else:
                await password_box.press("Enter")
        for _ in range(20):
            if await x_logged_in(page):
                return
            signal = await x_security_signal(page)
            if signal:
                raise RuntimeError(signal)
            await page.wait_for_timeout(800)
    except Exception as exc:
        if isinstance(exc, RuntimeError):
            raise
        raise RuntimeError(await x_page_diagnostic(page, "login", username, exc)) from exc
    raise RuntimeError(await x_page_diagnostic(page, "login", username))


async def scrape_x_term(page, term, limit):
    url = "https://x.com/search?q=" + quote_plus(term) + "&src=typed_query&f=live"
    try:
        await page.goto(url, wait_until="domcontentloaded", timeout=45000)
        await page.wait_for_timeout(1200)
        signal = await x_security_signal(page)
        if signal:
            raise RuntimeError(signal)
        articles = page.locator('article[data-testid="tweet"]')
        try:
            await articles.first.wait_for(state="visible", timeout=9000)
        except Exception:
            body = (await page.locator("body").inner_text(timeout=2500))[:800]
            if re.search(r"\b(no results|nothing to see here|try searching for another)\b", body, re.I):
                return []
            raise RuntimeError(f"X search loaded without readable post cards. Page: {page.url}. Text: {body}")
        await smooth_preview_scroll(page, 180, steps=3, pause=0.09)
        found, previous, stagnant = [], 0, 0
        for _ in range(8):
            raw = await articles.evaluate_all(r"""els => els.map(article => {
              const textNode=article.querySelector('[data-testid="tweetText"]');
              const status=[...article.querySelectorAll('a[href*="/status/"]')].find(a=>/\/[^/]+\/status\/\d+/.test(a.getAttribute('href')||''));
              const href=status?.getAttribute('href')||'';
              const match=href.match(/^\/([^/]+)\/status\/(\d+)/);
              const time=article.querySelector('time[datetime]');
              const images=[...article.querySelectorAll('img[src*="twimg.com/media"]')].filter(i=>!/profile_images/.test(i.src)).map(i=>({url:i.src,alt:i.alt||''})).slice(0,4);
              return {text:textNode?.innerText?.trim()||'',handle:match?match[1]:'',url:href?new URL(href,location.origin).href.split('?')[0]:'',created_at:time?.dateTime||'',images};
            })""")
            seen={item["url"] for item in found}
            for item in raw:
                if item.get("text") and item.get("url") and item["url"] not in seen:
                    item.update(platform="x",source_keyword=term)
                    found.append(item);seen.add(item["url"])
                    if len(found)>=limit:break
            if len(found)>=limit:break
            stagnant=stagnant+1 if len(found)==previous else 0
            if stagnant>=2:break
            previous=len(found)
            await smooth_preview_scroll(page,650,steps=5,pause=0.08)
        signal=await x_security_signal(page)
        if signal:raise RuntimeError(signal)
        return found[:limit]
    except Exception as exc:
        if isinstance(exc, RuntimeError) and ("X is restricting" in str(exc) or "X redirected" in str(exc)):
            raise
        raise RuntimeError(await x_page_diagnostic(page, f"searching {term!r}", cause=exc)) from exc


async def x_profile_context(page, handle):
    await page.goto("https://x.com/"+quote_plus(handle),wait_until="domcontentloaded",timeout=35000)
    await page.wait_for_timeout(800)
    signal=await x_security_signal(page)
    if signal:raise RuntimeError(signal)
    bio_node=page.locator('[data-testid="UserDescription"]').first
    bio=(await bio_node.inner_text(timeout=3000)).strip() if await bio_node.count() else ""
    loc_node=page.locator('[data-testid="UserLocation"]').first
    location=(await loc_node.inner_text(timeout=2000)).strip() if await loc_node.count() else ""
    body=(await page.locator("body").inner_text(timeout=4000))[:6000]
    joined=re.search(r"Joined\s+([A-Za-z]+\s+\d{4})",body,re.I)
    created=joined.group(1) if joined else None
    age="Unknown"
    if created:
        try:
            joined_at=datetime.strptime(created,"%B %Y")
            age=f"About {max(0,(datetime.now(timezone.utc).replace(tzinfo=None)-joined_at).days//365)} years"
        except ValueError:pass
    return {"bio":bio[:1200],"profile_location":location[:200],"account_created":created,"account_age":age}


async def collect_x_posts(terms, per_term, total_limit, owner_id=None, x_account_id="default", comment_limit=0):
    try:
        from playwright.async_api import async_playwright
        from playwright_stealth import Stealth
    except ImportError as exc:
        raise RuntimeError("X browsing needs Playwright and playwright-stealth installed in GEOFF's virtual environment.") from exc
    username,password=get_x_credentials(owner_id,x_account_id)
    manager=await async_playwright().start()
    context=None
    try:
        profile_key=hashlib.sha256((str(owner_id or "default")+":"+username.casefold()).encode()).hexdigest()[:20]
        chrome_installed = bool(shutil.which("google-chrome") or shutil.which("google-chrome-stable"))
        profile_root = "x-chrome-profiles" if chrome_installed else "x-profiles"
        profile_dir=DATA/profile_root/profile_key
        profile_dir.mkdir(mode=0o700,parents=True,exist_ok=True)
        context=await manager.chromium.launch_persistent_context(user_data_dir=str(profile_dir),headless=False,viewport={"width":1280,"height":800},args=["--no-sandbox"],channel="chrome" if chrome_installed else None)
        await Stealth().apply_stealth_async(context)
        page=context.pages[0] if context.pages else await context.new_page()
        page._geoff_x_net_events=[]
        def record_response(response):
            try:
                if response.request.resource_type=="document" and response.status>=400:
                    parts=urlsplit(response.url)
                    page._geoff_x_net_events.append(f"HTTP {response.status} {parts.netloc}{parts.path[:100]}")
                    page._geoff_x_net_events=page._geoff_x_net_events[-8:]
            except Exception:pass
        page.on("response",record_response)
        app.state.live_page=page
        run_id=getattr(app.state,"current_run_id",None)
        if run_id:update_run(run_id,stage="X: signing in and opening search")
        async def x_login_step():
            try:
                return await login_x(page, username, password)
            except Exception as exc:
                raise RuntimeError(await x_page_diagnostic(page, "login", username, exc)) from exc
        await run_browser_step(run_id, owner_id, "X", "login or verification", x_login_step)
        found,by_url=[],{}
        for term_index,term in enumerate(terms,1):
            if len(found)>=total_limit:break
            if run_id:update_run(run_id,stage=f"X: searching keyword {term_index} of {len(terms)}")
            items = await run_browser_step(run_id, owner_id, "X", f"searching keyword {term_index} of {len(terms)}", lambda: scrape_x_term(page, term, per_term))
            for item in items:
                url=item.get("url","")
                if not url:continue
                if url in by_url:
                    if term not in by_url[url]["queries"]:by_url[url]["queries"].append(term)
                    continue
                item.update(platform="x",source_keyword=term,queries=[term],bio="",profile_location="",account_created=None,account_age="Unknown")
                by_url[url]=item;found.append(item)
                if len(found)>=total_limit:break
            await asyncio.sleep(0.4)
        profile_cache={}
        for index,post in enumerate(found,1):
            if run_id:update_run(run_id,stage=f"X: reading public author profile {index} of {len(found)}")
            handle=post.get("handle","")
            if not handle:continue
            if handle not in profile_cache:
                async def x_profile_step():
                    return await x_profile_context(page, handle)
                profile_cache[handle] = await run_browser_step(run_id, owner_id, "X", f"reading public author profile {index}", x_profile_step)
            post.update(profile_cache[handle])
            await asyncio.sleep(0.2)
        return found
    finally:
        app.state.live_page=None
        if context:
            try:await context.close()
            except Exception:pass
        await manager.stop()


# Platform adapter registry: add a collector here when a platform integration is ready.
# Reddit posts are read from the rendered public search results with Playwright.
PLATFORM_COLLECTORS = {"bluesky": collect_posts, "reddit": collect_reddit_posts, "x": collect_x_posts}


async def collect_platform_posts(platform, terms, per_term, total_limit, owner_id=None, bsky_account_id="default", reddit_account_id="default", x_account_id="default", comment_limit=0):
    collector = PLATFORM_COLLECTORS.get(platform)
    if collector is None:
        raise RuntimeError(f"The {platform} collector is not configured yet.")
    account_id = {"reddit":reddit_account_id,"x":x_account_id}.get(platform,bsky_account_id)
    return await collector(terms, per_term, total_limit, owner_id, account_id, comment_limit)


async def image_inputs(post):
    parts = []
    images=post.get("images",[])
    diagnostics={"found":len(images),"considered":min(len(images),2),"sent":0,"items":[]}
    async with httpx.AsyncClient(timeout=20) as client:
        for index,image in enumerate(images[:2],1):
            url = image.get("url", "")
            if not url.startswith("https://"):
                diagnostics["items"].append({"index":index,"status":"skipped: image URL is not HTTPS"})
                continue
            try:
                response = await client.get(url)
                if response.is_error:
                    diagnostics["items"].append({"index":index,"status":f"download failed: HTTP {response.status_code}"})
                    continue
                if len(response.content) > 3_000_000:
                    diagnostics["items"].append({"index":index,"status":"skipped: image exceeds 3 MB","bytes":len(response.content)})
                    continue
                mime = response.headers.get("content-type", "image/jpeg").split(";")[0].strip().lower()
                if not mime.startswith("image/"):
                    diagnostics["items"].append({"index":index,"status":"skipped: response was not an image","content_type":mime})
                    continue
                encoded = base64.b64encode(response.content).decode()
                parts.append({"type": "image_url", "image_url": {"url": f"data:{mime};base64,{encoded}"}})
                diagnostics["sent"]+=1
                diagnostics["items"].append({"index":index,"status":"attached to model request","content_type":mime,"bytes":len(response.content)})
            except httpx.RequestError as exc:
                diagnostics["items"].append({"index":index,"status":f"download error: {type(exc).__name__}"})
                continue
    diagnostics["not_considered_due_to_two_image_limit"]=max(0,len(images)-2)
    return parts,diagnostics


async def expand_keywords(seed_posts, seeds):
    corpus = "\n".join(
        f"Keyword={p.get('source_keyword')} | Platform={p.get('platform','')} | Community={p.get('subreddit','')} | @{p.get('handle')} | Bio={p.get('bio','')} | Post={p.get('text','')} | Comments={json.dumps(p.get('comments',[])[:8],ensure_ascii=False)}"
        for p in seed_posts[:20]
    )
    prompt = (
        "Starting keywords: " + ", ".join(seeds) + "\n\n"
        "Public social-media posts collected for those keywords:\n" + corpus + "\n\n"
        "Suggest 5 to 10 specific contextual search terms, phrases, names, or technical concepts "
        "that would find related posts. Return only JSON: "
        '{"contextual_keywords":["term", "..."]}'
    )
    text = await ask_model([
        {"role": "system", "content": "You expand social-media research search terms. Return valid JSON only."},
        {"role": "user", "content": prompt},
    ])
    data = parse_json(text)
    return [str(x).strip() for x in data.get("contextual_keywords", []) if str(x).strip()][:10]



async def analyze_post(post):
    platform = post.get("platform", "social-media")
    prompt = (
        f"Analyze one public {platform} post for a research workflow. Return valid JSON only. "
        "Identify the post language using a short language code such as en, ar, fa, es, or und. "
        "If the post is not English, translate it into English; otherwise translated_text must be an empty string. "
        "Analyze intent and topics. Estimate the author's likely general base using the supplied public bio, post, visible images, and discussion context. "
        "Do not require an explicit residence statement: concrete circumstantial clues may support a tentative city candidate. "
        "Consider repeated first-person place references, local organizations or workplaces, recurring community context, and recognizable public landmarks. "
        "Treat a single suggestive clue as low confidence; multiple consistent clues can raise confidence. "
        "Use only material supplied in this prompt; do not assume access to other posts, account history, or external facts. "
        "Separate a likely usual base from travel, event attendance, employment, quotations, reposts, and places merely discussed. "
        "A location mentioned by a commenter is not by itself evidence of the author's location. "
        "Language, names, and stereotypes are not location evidence. "
        "Return the most plausible city when at least one concrete clue supports it, and label weak candidates low confidence; "
        "use region or country if a city cannot reasonably be distinguished. Return null only when there is no usable geographic clue. "
        "Never infer a home address, neighborhood, street, coordinates, or current/live whereabouts. "
        "Use city, region, country formatting when available. In location_basis, say bio, first_person_post, contextual, or none. "
        "In location_evidence, quote or summarize the supplied clues and explain why they weakly or strongly support the candidate; do not invent facts. "
        "For Reddit, use comments as discussion context, not as evidence of the original author's intent. "
        "Describe visible content from any supplied image payload in image_summary. If no image payload is supplied, leave image_summary empty; do not infer image contents from alt text alone. "
        "Return comment_summary and comment_themes separately; if there are no comments, use empty values. "
        "Return keys: language, translated_text, intent, intent_evidence, topics, relevance, "
        "author_location, location_confidence, location_basis, location_evidence, image_summary, comment_summary, comment_themes.\\n\\n"
        f"Handle: @{post.get('handle','')}\\n"
        f"Community: {post.get('subreddit','')}\\n"
        f"Public bio: {post.get('bio','')}\\n"
        f"Account age: {post.get('account_age','Unknown')}\\n"
        f"Post date: {post.get('created_at','Unknown')}\\n"
        f"Post text: {post.get('text','')}\\n"
        "Top public comments (context only): " + json.dumps(post.get("comments", [])[:8], ensure_ascii=False) + "\\n"
        "Image alt text: " + "; ".join(i.get("alt", "") for i in post.get("images", []))
    )
    content = [{"type": "text", "text": prompt}]
    image_parts,image_diagnostics=await image_inputs(post)
    post["image_diagnostics"]=image_diagnostics
    content.extend(image_parts)
    raw = await ask_model([
        {"role": "system", "content": "Analyze the supplied public post and images. Return valid JSON only."},
        {"role": "user", "content": content},
    ])
    return parse_json(raw) or {"model_response": raw}

async def normalize_author_location(candidate):
    """Resolve a supported location candidate to a public city/region/country label."""
    if not isinstance(candidate, str):
        return ""
    candidate = candidate.strip()[:120]
    if not candidate:
        return ""

    with closing(connect_db()) as conn:
        cached = conn.execute(
            "SELECT country,geography FROM geocode_cache WHERE candidate=?",
            (candidate.casefold(),),
        ).fetchone()
    if cached and cached["geography"] and place_lookup_done(cached["geography"]):
        return cached["geography"]

    try:
        async with app.state.geocode_lock:
            elapsed = asyncio.get_running_loop().time() - app.state.last_geocode
            if elapsed < 1.1:
                await asyncio.sleep(1.1 - elapsed)
            async with httpx.AsyncClient(
                timeout=12,
                headers={"User-Agent": "GEOFF/1.0 (local research application)"},
            ) as client:
                response = await client.get(
                    "https://nominatim.openstreetmap.org/search",
                    params={
                        "q": candidate,
                        "format": "jsonv2",
                        "addressdetails": 1,
                        "limit": 5,
                    },
                )
            app.state.last_geocode = asyncio.get_running_loop().time()

        response.raise_for_status()
        results = response.json()
        if cached and cached["geography"]:
            remember_public_place_center(cached["geography"], results)
            return cached["geography"]
        # Pick the strongest name match among the geocoder's candidates. Keep
        # only city-level and broader address fields for the geography label.
        candidate_words = set(re.findall(r"[a-z0-9]+", candidate.casefold()))
        ranked = []
        for result in results:
            address = result.get("address", {})
            locality = next((address.get(key) for key in ("city", "town", "village", "municipality", "hamlet") if address.get(key)), "")
            region = next((address.get(key) for key in ("state", "province", "region") if address.get(key)), "")
            country = str(address.get("country", "")).strip()
            if not (locality or region or country):
                continue
            searchable = " ".join((str(result.get("name", "")), str(result.get("display_name", "")), str(locality), str(region), country)).casefold()
            result_words = set(re.findall(r"[a-z0-9]+", searchable))
            overlap = len(candidate_words & result_words)
            # Prefer actual populated places over administrative boundaries.
            place_bonus = 2 if result.get("class") == "place" else 0
            ranked.append((overlap + place_bonus, float(result.get("importance", 0) or 0), locality, region, country))
        if ranked:
            _, _, locality, region, country = max(ranked, key=lambda item: (item[0], item[1]))
            geography = ", ".join(part for part in (locality, region, country) if part)
            if geography:
                remember_public_place_center(geography, results)
            with closing(connect_db()) as conn:
                conn.execute(
                    "INSERT INTO geocode_cache(candidate,country,geography) VALUES(?,?,?) "
                    "ON CONFLICT(candidate) DO UPDATE SET country=excluded.country, geography=excluded.geography",
                    (candidate.casefold(), country, geography),
                )
                conn.commit()
            return geography
    except Exception:
        pass

    return cached["geography"] if cached and cached["geography"] else candidate


def place_key(value):
    text = unicodedata.normalize("NFKD", str(value or "").casefold())
    return " ".join("".join(c for c in text if not unicodedata.combining(c)).split())


def place_radius_km(latitude, longitude, bounds, default):
    """Approximate the radius of a public place's bounding box."""
    def distance(lat, lon):
        a, b = math.radians(latitude), math.radians(lat)
        dlat, dlon = b - a, math.radians(lon - longitude)
        h = math.sin(dlat / 2) ** 2 + math.cos(a) * math.cos(b) * math.sin(dlon / 2) ** 2
        return 6371 * 2 * math.asin(math.sqrt(min(1, max(0, h))))
    try:
        south, north, west, east = map(float, bounds)
        radius = max(distance(lat, lon) for lat in (south, north) for lon in (west, east))
        return max(1, min(2500, radius)) if math.isfinite(radius) and radius > 0 else default
    except (TypeError, ValueError, OverflowError):
        return default


def remember_public_place_center(location, results):
    """Reuse geocoder results only for matching public place centers."""
    parts = [place_key(part) for part in location.split(",") if part.strip()]
    if not parts or re.match(r"^\d+\s", parts[0]):
        return

    scales = {
        "city": "city", "town": "town", "village": "town", "municipality": "city",
        "county": "region", "state": "region", "province": "region", "region": "region",
        "state_district": "region", "country": "country",
    }
    matches = []
    for result in results:
        try:
            address = result.get("address") or {}
            kind = result.get("addresstype") or result.get("type")
            scale = scales.get(kind)
            name = place_key(result.get("name") or address.get(kind))
            address_values = {place_key(value) for value in address.values() if isinstance(value, str)}
            if not scale or name != parts[0] or any(part not in address_values for part in parts[1:]):
                continue
            lat, lon = float(result["lat"]), float(result["lon"])
            if not (-90 <= lat <= 90 and -180 <= lon <= 180):
                continue
            jurisdiction = (place_key(address.get("country")), place_key(address.get("state") or address.get("province")))
            default_radius = {"city": 20, "town": 8, "region": 250, "country": 700}[scale]
            point = {
                "location": location, "lat": lat, "lon": lon, "scale": scale,
                "radius_km": place_radius_km(lat, lon, result.get("boundingbox"), default_radius),
                "confidence": 0.9, "source": "OpenStreetMap Nominatim",
            }
            matches.append((jurisdiction, float(result.get("importance") or 0), point))
        except (AttributeError, KeyError, TypeError, ValueError):
            continue
    if not matches:
        point = None
    elif len({item[0] for item in matches}) > 1:
        point = {"ambiguous": True}
    else:
        point = max(matches, key=lambda item: item[1])[2]
    with closing(connect_db()) as conn:
        conn.execute("INSERT OR REPLACE INTO map_place_centers(candidate,point) VALUES(?,?)", (place_key(location), json.dumps(point)))
        conn.commit()


def public_place_center(location):
    with closing(connect_db()) as conn:
        cached = conn.execute("SELECT point FROM map_place_centers WHERE candidate=?", (place_key(location),)).fetchone()
    return json.loads(cached["point"]) if cached else None


def place_lookup_done(location):
    with closing(connect_db()) as conn:
        return conn.execute("SELECT 1 FROM map_place_centers WHERE candidate=?", (place_key(location),)).fetchone() is not None


async def model_place_centers(locations):
    """Ask the configured model for approximate centers of broad place labels."""
    prompt = (
        "Resolve each public place label to the approximate center of that city, town, region or country. "
        "Use the full label to disambiguate. Never locate a person, street, address or live whereabouts. "
        "Skip ambiguous labels or labels more specific than a town. Return JSON only as "
        '{"points":[{"location":"exact input","latitude":0,"longitude":0,"scale":"city|town|region|country",'
        '"radius_km":20,"confidence":0.7}]}. Radius should reflect the size of the named area. '
        "Confidence measures the place-center estimate, from 0 to 1. Places: " + json.dumps(locations, ensure_ascii=False)
    )
    raw = await ask_model([
        {"role": "system", "content": "Resolve broad geographic place names. Return valid JSON only."},
        {"role": "user", "content": prompt},
    ], timeout=90)
    allowed = set(locations)
    points = {}
    for item in (parse_json(raw) or {}).get("points", []):
        try:
            name = str(item.get("location", "")).strip()
            lat, lon = float(item.get("latitude")), float(item.get("longitude"))
            scale = str(item.get("scale", "")).lower()
            radius, confidence = float(item.get("radius_km")), float(item.get("confidence"))
            if (name in allowed and scale in {"city", "town", "region", "country"}
                    and -90 <= lat <= 90 and -180 <= lon <= 180
                    and math.isfinite(radius) and radius > 0 and 0.6 <= confidence <= 1):
                points[name] = {
                    "location": name, "lat": lat, "lon": lon, "scale": scale,
                    "radius_km": max({"city": 5, "town": 2, "region": 50, "country": 100}[scale], min(2500, radius)),
                    "confidence": min(0.65, confidence),
                    "source": "Model estimate",
                }
        except (AttributeError, TypeError, ValueError):
            continue
    return points


async def resolve_map_coordinates(locations):
    """Resolve distinct place labels; prefer a checked public center to a model estimate."""
    locations = list(dict.fromkeys(str(place).strip()[:160] for place in locations if str(place).strip()))
    model_points = {}
    for start in range(0, len(locations), 25):
        try:
            model_points.update(await model_place_centers(locations[start:start + 25]))
        except (RuntimeError, HTTPException, ValueError, TypeError, AttributeError):
            # A model outage should not prevent using a verified public center.
            continue
    points = []
    for location in locations:
        public_point = public_place_center(location)
        point = None if public_point and public_point.get("ambiguous") else public_point or model_points.get(location)
        if point:
            points.append({**point, "location": location})
    return points


def apply_map_point(post, point):
    post["latitude"] = point["lat"]
    post["longitude"] = point["lon"]
    post["coordinate_scale"] = point["scale"]
    post["coordinate_radius_km"] = point["radius_km"]
    post["coordinate_confidence"] = point["confidence"]
    post["coordinate_source"] = point["source"]


def has_map_coordinates(post):
    try:
        lat, lon = float(post.get("latitude")), float(post.get("longitude"))
        return -90 <= lat <= 90 and -180 <= lon <= 180
    except (TypeError, ValueError):
        return False


async def enrich_run_coordinates(posts):
    locations = list(dict.fromkeys(
        str(post.get("geography") or "").strip()
        for post in posts if not has_map_coordinates(post) and str(post.get("geography") or "").strip()
    ))
    if not locations:
        return
    points = {place_key(point["location"]): point for point in await resolve_map_coordinates(locations)}
    for post in posts:
        if has_map_coordinates(post):
            continue
        location = str(post.get("geography") or "").strip()
        point = points.get(place_key(location))
        if point:
            apply_map_point(post, point)
            post["coordinate_status"] = "Approximate public place center"
        elif location:
            post["coordinate_status"] = "No reliable place center found"


def output_records(run):
    records = []
    _, model, _ = model_config()

    for post in run.get("results", []):
        analysis = post.get("analysis", {})
        if not isinstance(analysis, dict):
            analysis = {}

        translated = str(analysis.get("translated_text") or "").strip()
        geography = str(post.get("geography") or "").strip()
        queries = post.get("queries") or (
            [post["source_keyword"]] if post.get("source_keyword") else []
        )

        row = {
            "item_id": post.get("url", ""),
            "platform": post.get("platform", run.get("platform", "bluesky")),
            "author": post.get("handle", ""),
            "published_at": post.get("created_at", ""),
            "url": post.get("url", ""),
            "language": str(analysis.get("language") or "und").strip().lower(),
            "original_text": post.get("text", ""),
            "translated_text": translated,
            "translation_provider": "vt_arc" if translated else "",
            "translation_model": model if translated else "",
            "queries": "; ".join(queries),
            "geography": geography,
            "latitude": post.get("latitude", ""),
            "longitude": post.get("longitude", ""),
            "coordinate_scale": post.get("coordinate_scale", ""),
            "coordinate_radius_km": post.get("coordinate_radius_km", ""),
            "coordinate_confidence": post.get("coordinate_confidence", ""),
            "coordinate_source": post.get("coordinate_source", ""),
            "coordinate_status": post.get("coordinate_status", ""),
            "run_id": run.get("id", ""),
            "is_new": "TRUE" if post.get("is_new") else "FALSE",
        }

        details = {
            "intent": analysis.get("intent", ""),
            "intent_evidence": analysis.get("intent_evidence", ""),
            "author_bio": post.get("bio", ""),
            "account_created": post.get("account_created", ""),
            "account_age": post.get("account_age", "Unknown"),
            "location_confidence": analysis.get("location_confidence", ""),
            "location_basis": analysis.get("location_basis", ""),
            "location_evidence": analysis.get("location_evidence", ""),
            "location_candidate": analysis.get("author_location") or analysis.get("location_candidate") or analysis.get("geography") or analysis.get("location", ""),
            "location_status": post.get("location_status", ""),
            "coordinate_status": post.get("coordinate_status", ""),
            "location_resolution": post.get("coordinate_source") or ("Place label only" if post.get("geography") else "Not geocoded"),
            "comments": post.get("comments", []),
            "comment_collection_error": post.get("comment_collection_error", ""),
            "comment_summary": analysis.get("comment_summary", ""),
            "comment_themes": analysis.get("comment_themes", []),
            "topics": analysis.get("topics", []),
            "image_summary": analysis.get("image_summary", ""),
            "image_diagnostics": post.get("image_diagnostics", {}),
            "analysis_error": post.get("analysis_error", ""),
        }
        records.append({"row": row, "details": details})

    return records


def normalize_location_confidence(value):
    """Accept the model's expected labels plus common verbal/numeric variants."""
    if isinstance(value, (int, float)):
        if value >= 0.75:
            return "high"
        if value >= 0.4:
            return "medium"
        if value > 0:
            return "low"
        return "none"
    text=str(value or "").strip().casefold()
    if re.search(r"\b(high|strong|very likely)\b",text):
        return "high"
    if re.search(r"\b(medium|moderate|likely)\b",text):
        return "medium"
    if re.search(r"\b(low|weak|tentative|possible|uncertain)\b",text):
        return "low"
    if re.search(r"\b(none|unknown|no evidence|insufficient)\b",text):
        return "none"
    return ""


async def finalize_post(post, run_id):
    analysis = post.get("analysis", {})
    if not isinstance(analysis, dict):
        analysis = {}

    candidate=(analysis.get("author_location")
               or analysis.get("location_candidate")
               or analysis.get("geography")
               or analysis.get("location"))
    if isinstance(candidate,dict):
        candidate=candidate.get("city") or candidate.get("location") or candidate.get("name")
    if isinstance(candidate,list):
        candidate=next((item for item in candidate if isinstance(item,str) and item.strip()),"")
    candidate=str(candidate or "").strip()
    raw_confidence=analysis.get("location_confidence", analysis.get("confidence"))
    confidence=normalize_location_confidence(raw_confidence)
    evidence=str(analysis.get("location_evidence") or "").strip()

    if not candidate or candidate.casefold() in {"none","null","unknown","n/a","not available"}:
        post["geography"]=""
        post["location_status"]="No location candidate returned by the model."
    elif confidence=="none":
        # If the model supplied both a concrete candidate and supporting clues
        # but used an ambiguous confidence label, keep it as a tentative lead.
        raw_text=str(raw_confidence or "").strip().casefold()
        if evidence or "unknown" in raw_text:
            confidence="low"
            analysis["location_confidence"]="low"
            post["geography"]=await normalize_author_location(candidate)
            post["location_status"]="Candidate retained as low confidence because the model supplied location clues."
        else:
            post["geography"]=""
            post["location_status"]="Model marked the candidate as unknown and supplied no location evidence."
    elif confidence in {"high","medium","low"}:
        if confidence != str(raw_confidence or "").strip().casefold():
            analysis["location_confidence"]=confidence
        post["geography"]=await normalize_author_location(candidate)
        post["location_status"]=(f"{confidence.title()} confidence candidate: {post['geography']}") if post["geography"] else "Candidate could not be normalized."
    else:
        # A present candidate with a nonempty but unfamiliar confidence value
        # is not silently discarded; preserve it with an explicit low label.
        confidence="low" if candidate else ""
        if confidence:
            analysis["location_confidence"]="low"
            post["geography"]=await normalize_author_location(candidate)
            post["location_status"]="Candidate retained at low confidence; the model used an unrecognized confidence label."
        else:
            post["geography"]=""
            post["location_status"]="Model did not provide a usable confidence value."
    post["run_id"] = run_id

    with closing(connect_db()) as conn:
        cursor = conn.execute(
            "INSERT OR IGNORE INTO seen_posts(item_id,first_seen_run) VALUES(?,?)",
            (post.get("url", ""), run_id),
        )
        conn.commit()
        post["is_new"] = cursor.rowcount == 1



async def run_pipeline(run_id, seeds, seed_limit, final_limit, platform="bluesky", owner_id=None, bsky_account_id="default", reddit_account_id="default", x_account_id="default", comment_limit=8):
    try:
        update_run(run_id, status="running", stage="Searching initial keywords")
        seed_posts = await collect_platform_posts(
            platform, seeds, seed_limit, max(seed_limit, seed_limit * len(seeds)), owner_id, bsky_account_id, reddit_account_id, x_account_id, 0
        )

        update_run(run_id, stage="Finding contextual keywords")
        expanded = await expand_keywords(seed_posts, seeds)

        update_run(
            run_id,
            expanded=json.dumps(expanded),
            stage="Searching original and contextual keywords",
        )
        all_terms = list(dict.fromkeys(seeds + expanded))
        final_posts = await collect_platform_posts(platform, all_terms, 4, final_limit, owner_id, bsky_account_id, reddit_account_id, x_account_id, comment_limit)

        if platform == "reddit":
            # Keep expanded-search results first, then use first-pass Reddit
            # matches as a fallback so an empty second pass cannot discard posts.
            combined = {}
            for post in final_posts + seed_posts:
                post_url = post.get("url", "")
                if not post_url:
                    continue
                if post_url in combined:
                    existing_queries = combined[post_url].setdefault("queries", [])
                    for query in post.get("queries", []):
                        if query not in existing_queries:
                            existing_queries.append(query)
                else:
                    combined[post_url] = post
                if len(combined) >= final_limit:
                    break
            final_posts = list(combined.values())
        if not final_posts:
            update_run(run_id, stage=f"No matching {platform.title()} posts were collected; check the search page and diagnostics")

        update_run(run_id, stage=f"Analyzing {len(final_posts)} posts sequentially" if final_posts else "No matching posts were collected")
        results = []
        for index, post in enumerate(final_posts, 1):
            update_run(run_id, stage=f"Analyzing post {index} of {len(final_posts)}")
            try:
                post["analysis"] = await analyze_post(post)
                await finalize_post(post, run_id)
            except Exception as exc:
                post["analysis_error"] = str(exc)[:500]
                post["run_id"] = run_id
                post["is_new"] = False
            results.append(post)

        if any(post.get("geography") and not has_map_coordinates(post) for post in results):
            update_run(run_id, stage="Resolving map coordinates")
            try:
                await enrich_run_coordinates(results)
            except Exception:
                for post in results:
                    if post.get("geography") and not has_map_coordinates(post):
                        post["coordinate_status"] = "Coordinate lookup failed; retry in Heatmap"

        update_run(
            run_id,
            status="complete",
            stage="Complete",
            results=json.dumps(results, ensure_ascii=False),
        )
    except asyncio.CancelledError:
        update_run(run_id,status="cancelled",stage="Cancelled",error=None,results="[]")
    except Exception as exc:
        update_run(run_id, status="error", stage="Stopped", error=str(exc)[:1500])


async def queue_worker():
    """Run one Playwright/LLM job at a time across all browser sessions."""
    while True:
        with closing(connect_db()) as conn:
            row = conn.execute(
                "SELECT * FROM runs WHERE status='queued' AND owner_id IS NOT NULL ORDER BY queue_order, rowid LIMIT 1"
            ).fetchone()
        if not row:
            try:
                await asyncio.wait_for(app.state.queue_wakeup.wait(), timeout=1.0)
            except asyncio.TimeoutError:
                pass
            app.state.queue_wakeup.clear()
            continue
        run_id = row["id"]
        # Claim the queued row atomically so a concurrent cancel cannot revive it.
        with closing(connect_db()) as conn:
            claimed=conn.execute("UPDATE runs SET status='running',stage='Starting research',updated=CURRENT_TIMESTAMP WHERE id=? AND status='queued'",(run_id,))
            conn.commit()
        if claimed.rowcount!=1:
            continue
        app.state.current_owner = row["owner_id"]
        app.state.current_run_id = run_id
        try:
            seeds = json.loads(row["keywords"] or "[]")
            app.state.current_pipeline_task=asyncio.create_task(run_pipeline(run_id,seeds,row["seed_limit"] or 3,row["final_limit"] or 10,row["platform"] or "bluesky",row["owner_id"],row["bsky_account_id"] or "default",row["reddit_account_id"] or "default",row["x_account_id"] or "default",row["comment_limit"] if row["comment_limit"] is not None else 8))
            await app.state.current_pipeline_task
        finally:
            app.state.current_pipeline_task=None
            app.state.current_owner = None
            app.state.current_run_id = None

PAGE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>GEOFF</title>
<style>
:root{color-scheme:light;--bg:#f3f5f7;--panel:#fff;--line:#dce3e9;--text:#172535;--muted:#657487;--accent:#167c72;--accent-dark:#105f58;--soft:#e8f4f1}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);font:15px/1.5 system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}
main{max-width:1200px;margin:auto;padding:28px}
header{display:flex;justify-content:space-between;align-items:center;gap:24px;border-bottom:1px solid var(--line);padding:8px 0 20px}
.brand{display:flex;align-items:flex-end;gap:10px}.version{margin-bottom:4px;padding:3px 8px;border:1px solid var(--line);border-radius:999px;background:#fff;color:var(--muted);font-size:12px;font-weight:700;letter-spacing:.04em}h1{font-size:54px;line-height:1;letter-spacing:3px;margin:0;color:#14283b}
h2{font-size:21px;margin:4px 0 8px}
.muted,.hint{color:var(--muted);line-height:1.55}
.muted{font-size:14px;max-width:760px}
nav{display:flex;gap:8px;flex-wrap:wrap}
.tab,button{cursor:pointer;border:1px solid var(--line);border-radius:9px;padding:10px 15px;background:#fff;color:var(--text);font:600 14px system-ui,sans-serif}
.tab:hover,button:hover{border-color:var(--accent);color:var(--accent-dark)}
.tab.active,button.primary{background:var(--accent);color:#fff;border-color:var(--accent)}
button:disabled{cursor:not-allowed;opacity:.55}#run-results-link[hidden]{display:none}#run-results-link{margin-top:10px}
.page{display:none;padding-top:26px}
.page.active{display:block}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:16px}
.research-top{grid-template-columns:minmax(0,2fr) minmax(220px,1fr);align-items:start}
.card{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:20px;margin:16px 0;box-shadow:0 5px 20px rgba(28,48,70,.045)}
label{display:block;margin:12px 0 7px;font-weight:650}
input,textarea,select{width:100%;padding:12px;border:1px solid #cbd5df;border-radius:9px;background:#fff;color:var(--text);font:14px system-ui,sans-serif}
input:focus,textarea:focus,select:focus{outline:3px solid rgba(22,124,114,.16);border-color:var(--accent)}
textarea{min-height:112px;resize:vertical}
button{margin-top:13px}
.hint{font-size:12px}
.message{margin-top:10px;color:#8a4b08;white-space:pre-wrap;overflow-wrap:anywhere}
.ok{color:var(--accent-dark)}
.table-wrap{overflow:auto;max-height:calc(100vh - 250px);min-height:360px;width:100%;overscroll-behavior:contain;border:1px solid var(--line);border-radius:9px;background:#fff}.output-card{min-width:0;max-width:100%;overflow:hidden}#output table{width:max-content;min-width:100%;border-collapse:separate;border-spacing:0}#output th:first-child,#output td:first-child{position:sticky;left:0;background:#fff}#output th:first-child{z-index:3;background:#edf2f5}
table{border-collapse:collapse;min-width:1500px;width:100%;font-size:12px}
th,td{border-bottom:1px solid var(--line);padding:10px;text-align:left;vertical-align:top;max-width:300px;overflow-wrap:anywhere}
th{position:sticky;top:0;background:#edf2f5;color:#26394b}
td details{min-width:180px}
td pre{min-width:260px;max-height:240px;overflow:auto;white-space:pre-wrap;overflow-wrap:anywhere;background:#f5f7f9;border:1px solid var(--line);padding:12px;border-radius:8px;font:12px/1.5 ui-monospace,monospace}

.live-card{overflow:hidden}
.live-heading{display:flex;justify-content:space-between;align-items:center;gap:12px}
.live-heading h2{margin:0}
.live-badge{border:1px solid #cbd5df;border-radius:999px;padding:5px 10px;color:#526477;font-size:12px;white-space:nowrap}
.live-screen{position:relative;aspect-ratio:16/9;max-height:680px;display:grid;place-items:center;overflow:hidden;border-radius:10px;background:#101722}
.live-troubleshoot{margin-top:12px;padding:14px;border:1px solid #e7b66a;border-radius:11px;background:#fff9eb}.live-troubleshoot[hidden],#live-control-tools[hidden]{display:none}.live-troubleshoot p{margin:6px 0}.live-screen.interactive{outline:2px solid #e1a43e}.live-screen.interactive #live-image{cursor:crosshair}
.heatmap-file-input{display:none}.heatmap-file-picker{display:flex;align-items:center;gap:10px;flex-wrap:wrap}.heatmap-file-picker button{margin:0}.heatmap-file-picker span{font-size:13px;color:var(--muted)}
#heatmap-map{width:100%;height:min(68vh,680px);min-height:420px;border-radius:12px;overflow:hidden;background:#dce7eb}.leaflet-container{font:13px system-ui,sans-serif}#heatmap-legend{display:flex;align-items:center;gap:10px;color:var(--muted);font-size:12px;margin-top:12px}#heatmap-legend .legend-chip{display:inline-block;width:11px;height:11px;border-radius:50%;background:#168477}#heatmap-legend .mid{background:#df9b37}#heatmap-legend .low{background:#bd5960}#heatmap-legend .both{background:#8056b3}.heat-post{border-top:1px solid #dce3e9;margin-top:8px;padding-top:7px}.heat-post small{display:block;color:#657487}.heat-post p{margin:5px 0;font-size:12px}
#live-image{display:none;position:relative;z-index:1;width:100%;height:100%;object-fit:contain;object-position:center;background:transparent}
.live-screen.has-frame::before{content:"";position:absolute;inset:-16px;background:var(--live-frame-bg) center/cover no-repeat;filter:blur(18px) brightness(.42);transform:scale(1.06);pointer-events:none}
#live-empty{position:absolute;color:#d1d9e2;padding:18px;text-align:center}

.run-status{margin-top:14px;padding:16px 18px;border:1px solid var(--line);border-radius:12px;background:#f8fafb}
.queue-card{margin:9px 0 0;padding:12px;border:1px solid var(--line);border-radius:11px;background:#fff}
.queue-head{display:flex;justify-content:space-between;align-items:center;gap:8px}
.queue-name-form{display:flex;gap:6px;margin-top:7px}.queue-name-form input{min-width:0;padding:6px 8px;font-size:11px}.queue-name-form button{margin:0;padding:5px 8px;font-size:11px}
.queue-head strong{font-size:13px}.queue-session{color:var(--muted);font-size:11px}
.queue-list{display:grid;gap:6px;margin-top:8px;max-height:142px;overflow:auto}
.queue-item{display:flex;align-items:center;gap:8px;padding:7px 9px;border-radius:8px;background:#f6f8f9;font-size:11px}
.queue-item b{min-width:82px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.queue-item span:last-child{margin-left:auto;color:var(--muted);white-space:nowrap}
.queue-empty{padding:10px;text-align:center;color:var(--muted);font-size:11px}
.run-status-top{display:flex;align-items:center;gap:12px}
.run-status-indicator{width:28px;height:28px;flex:0 0 28px;display:grid;place-items:center;border-radius:50%;background:#e8f4f1;color:var(--accent-dark)}
.run-status[data-state="idle"] .run-status-indicator{display:none}
.run-spinner{display:none;width:17px;height:17px;border:2px solid #bddbd5;border-top-color:var(--accent);border-radius:50%;animation:run-spin .8s linear infinite}
.run-symbol{display:grid;place-items:center;font-weight:800}
.run-status-copy{min-width:0;flex:1;overflow-wrap:anywhere}
.run-status-copy strong{display:block;font-size:14px;color:var(--text);overflow-wrap:anywhere}
#run-status-detail{margin-top:2px;color:var(--muted);font-size:12px;line-height:1.45;overflow-wrap:anywhere}
.run-percent{font-size:12px;font-weight:700;color:var(--muted);font-variant-numeric:tabular-nums}
.run-progress-track{height:6px;margin-top:13px;overflow:hidden;border-radius:99px;background:#e3e9ed}
.run-progress-bar{position:relative;width:0;height:100%;border-radius:99px;background:var(--accent);transition:width .5s ease}
.run-status[data-state="queued"] .run-progress-bar,.run-status[data-state="running"] .run-progress-bar{background:linear-gradient(90deg,var(--accent),#54b9a5,var(--accent));background-size:200% 100%;animation:run-shimmer 1.8s linear infinite}
.run-status[data-state="queued"] .run-spinner,.run-status[data-state="running"] .run-spinner{display:block}
.run-status[data-state="queued"] .run-symbol,.run-status[data-state="running"] .run-symbol{display:none}
.run-status[data-state="error"] .run-status-indicator{background:#fff0ed;color:#a33d2b}
.run-status[data-state="error"] .run-symbol{color:#a33d2b}
@keyframes run-spin{to{transform:rotate(360deg)}}
@keyframes run-shimmer{to{background-position:-200% 0}}

.account-subtabs{display:flex;gap:8px;flex-wrap:wrap;margin:18px 0}
.account-subtab{border:1px solid var(--line);border-radius:9px;padding:9px 14px;background:#fff;color:var(--text);font:600 14px system-ui,sans-serif;cursor:pointer}
.account-subtab:hover{border-color:var(--accent);color:var(--accent-dark)}
.account-subtab.active{background:var(--accent);border-color:var(--accent);color:#fff}
.account-panel{display:none}
.account-panel.active{display:block}

main{max-width:1440px;padding:18px 24px}
#research.page{padding-top:12px}
#research>h2{margin:0}
#research>p{margin:3px 0 12px}
.research-dashboard{display:grid;grid-template-columns:minmax(390px,.92fr) minmax(500px,1.08fr);gap:14px;height:calc(100vh - 240px);min-height:460px;max-height:760px}
.research-left{display:grid;grid-template-rows:auto minmax(0,1fr);gap:12px;min-height:0}
.research-controls{margin:0;padding:13px}
.research-controls .research-top{grid-template-columns:minmax(0,1.6fr) minmax(145px,1fr);gap:12px}
.research-controls .grid:not(.research-top){gap:12px}
.research-controls label{margin:6px 0 4px}
.research-controls textarea{min-height:62px;padding:9px}
.research-controls input,.research-controls select{padding:9px}
.research-controls .hint{margin:3px 0}
.research-controls button{margin-top:7px;padding:8px 12px}
.research-controls .run-status{margin-top:8px;padding:8px 11px}
.research-controls .run-progress-track{margin-top:7px}
.live-card{display:flex;flex-direction:column;min-height:0;margin:0;padding:13px}
.live-heading h2{font-size:17px}
.live-screen{flex:1;min-height:170px;max-height:none;aspect-ratio:unset}
.output-card{display:flex;flex-direction:column;min-height:0;margin:0;padding:13px}
.output-card h2{margin:0}
.output-card .table-wrap{flex:1;min-height:250px;max-height:none}
.analysis-animation{display:none;position:absolute;inset:0;align-items:center;justify-content:center;gap:clamp(16px,4vw,46px);padding:22px;color:#edf6f5;background:radial-gradient(ellipse at 30% 45%,#193b45 0%,#101a29 55%,#0b1320 100%)}
.live-screen.analysis-mode #live-image,.live-screen.analysis-mode #live-empty{display:none!important}
.live-screen.analysis-mode .analysis-animation{display:flex}
.analysis-visual{position:relative;width:clamp(130px,17vw,210px);height:clamp(130px,17vw,210px);flex:0 0 auto;display:grid;place-items:center}
.analysis-orbit{position:absolute;inset:8%;border:1px solid rgba(108,232,206,.38);border-radius:50%;animation:analysis-spin 8s linear infinite}
.analysis-orbit.orbit-two{inset:23%;border-color:rgba(132,174,255,.5);animation-direction:reverse;animation-duration:6s}
.analysis-orbit i{position:absolute;top:8%;left:17%;width:8px;height:8px;border-radius:50%;background:#6ce8ce;box-shadow:0 0 15px #6ce8ce}
.analysis-orbit.orbit-two i{top:auto;left:auto;right:5%;bottom:24%;background:#83aeff;box-shadow:0 0 14px #83aeff}
.analysis-core{width:58px;height:58px;display:grid;place-items:center;border:1px solid rgba(108,232,206,.65);border-radius:18px;background:rgba(24,66,70,.8);color:#8cf0d8;font-size:25px;font-weight:800;box-shadow:0 0 32px rgba(108,232,206,.22);animation:analysis-pulse 2.2s ease-in-out infinite}
.analysis-scan{position:absolute;left:17%;right:17%;height:1px;background:linear-gradient(90deg,transparent,#8cf0d8,transparent);box-shadow:0 0 12px #6ce8ce;animation:analysis-scan 2.6s ease-in-out infinite}
.analysis-copy{width:min(390px,48%);min-width:190px}
.analysis-kicker{display:block;margin-bottom:8px;color:#80e4cd;font-size:10px;font-weight:750;letter-spacing:1.5px}
.analysis-copy strong{display:block;color:#fff;font-size:clamp(17px,2vw,23px);line-height:1.2}
.analysis-copy p{margin:8px 0 15px;color:#b6c7d3;font-size:12px;line-height:1.5}
.analysis-meter{height:5px;overflow:hidden;border-radius:99px;background:rgba(226,240,245,.17)}
.analysis-meter span{display:block;width:8%;height:100%;border-radius:99px;background:linear-gradient(90deg,#4ec8ae,#a0ffe4);box-shadow:0 0 12px rgba(108,232,206,.65);transition:width .5s ease}
.analysis-copy small{display:block;margin-top:7px;color:#9fb2c1;font-size:10px}
.live-screen.analysis-done .analysis-orbit,.live-screen.analysis-done .analysis-core,.live-screen.analysis-done .analysis-scan{animation-play-state:paused}
@keyframes analysis-spin{to{transform:rotate(360deg)}}
@keyframes analysis-pulse{50%{transform:scale(1.08);box-shadow:0 0 44px rgba(108,232,206,.42)}}
@keyframes analysis-scan{0%,100%{top:25%;opacity:.2}50%{top:75%;opacity:1}}
@media(max-width:980px){.research-dashboard{height:auto;max-height:none;min-height:0;grid-template-columns:1fr}.research-left{grid-template-rows:auto minmax(300px,45vh)}.output-card .table-wrap{max-height:55vh}.analysis-animation{min-height:280px}}
@media(max-height:760px) and (min-width:981px){.research-dashboard{height:calc(100vh - 215px);min-height:430px}.research-controls textarea{min-height:54px}.research-controls .run-status{padding:6px 10px}}
@media(max-width:600px){.analysis-animation{flex-direction:column;gap:8px;text-align:center}.analysis-visual{width:120px;height:120px}.analysis-copy{width:100%;min-width:0}}
@media(prefers-reduced-motion:reduce){.analysis-orbit,.analysis-core,.analysis-scan{animation:none!important}}
@media(prefers-reduced-motion:reduce){.run-spinner,.run-progress-bar{animation:none;transition:none}}
@media(max-width:720px){main{padding:16px}header{align-items:flex-start;flex-direction:column}h1{font-size:45px}.grid,.research-top{grid-template-columns:1fr}}

/* GEOFF overview layout refinement */
.research-dashboard{grid-template-columns:minmax(340px,.88fr) minmax(520px,1.12fr);grid-template-rows:auto minmax(0,1fr);grid-template-areas:"controls live" "output live";height:calc(100vh - 240px);min-height:500px;max-height:800px}
.research-left{display:contents}
.research-controls{grid-area:controls}
.live-card{grid-area:live;min-height:0}
.output-card{grid-area:output}
.output-card .table-wrap{min-height:0}
.live-screen{min-height:0}
.analysis-animation{gap:clamp(14px,2.5vw,34px);padding:clamp(16px,2.8vw,30px)}
.analysis-visual{width:clamp(125px,15vw,190px);height:clamp(125px,15vw,190px)}
.analysis-copy{width:min(440px,53%);min-width:170px}
.analysis-meter{position:relative}
.analysis-meter span{width:34%;animation:analysis-meter-drift 1.8s ease-in-out infinite}
.live-screen.analysis-done .analysis-meter span{width:100%!important;transform:none;animation:none}
@keyframes analysis-meter-drift{0%{transform:translateX(-110%)}100%{transform:translateX(300%)}}

.results-empty{min-height:100%;display:grid;place-content:center;justify-items:center;gap:10px;padding:28px 24px;text-align:center;background:radial-gradient(ellipse at 50% 0%,#f5faf9 0%,#fff 65%)}
.results-empty-mark{width:54px;height:54px;display:flex;align-items:flex-end;justify-content:center;gap:5px;padding:12px;border:1px solid #d9ebe7;border-radius:17px;background:linear-gradient(145deg,#f1faf7,#fff);box-shadow:0 8px 22px rgba(22,124,114,.08)}
.results-empty-mark span{width:6px;border-radius:5px;background:linear-gradient(180deg,#56bba8,#167c72)}
.results-empty-mark span:nth-child(1){height:13px;opacity:.55}
.results-empty-mark span:nth-child(2){height:25px}
.results-empty-mark span:nth-child(3){height:18px;opacity:.75}
.results-empty-copy{max-width:380px}
.results-empty-kicker{display:block;color:var(--accent);font-size:10px;font-weight:750;letter-spacing:1.5px}
.results-empty-copy strong{display:block;margin-top:4px;color:var(--text);font-size:17px}
.results-empty-copy p{margin:5px 0 0;color:var(--muted);font-size:12px;line-height:1.55}
.results-empty-tags{display:flex;flex-wrap:wrap;justify-content:center;gap:6px;margin-top:4px}
.results-empty-tags span{padding:4px 8px;border:1px solid #e1e9ed;border-radius:999px;background:#fff;color:#647487;font-size:10px}

@media(max-width:980px){
  .research-dashboard{height:auto;max-height:none;min-height:0;grid-template-columns:minmax(0,1fr);grid-template-rows:auto auto auto;grid-template-areas:"controls" "output" "live";gap:12px}
  .research-left{display:contents}
  .output-card{min-height:330px}
  .output-card .table-wrap{max-height:55vh}
  .live-card{min-height:440px}
  .live-screen{min-height:300px}
  .analysis-animation{min-height:280px}
}
@media(max-width:600px){
  .live-card{min-height:380px}
  .live-screen{min-height:250px}
  .analysis-animation{flex-direction:column;gap:8px;text-align:center;padding:16px}
  .analysis-visual{width:120px;height:120px}
  .analysis-copy{width:100%;min-width:0}
}
@media(prefers-reduced-motion:reduce){.analysis-meter span{animation:none!important}}


.auth-overlay{position:fixed;inset:0;z-index:2000;display:grid;place-items:center;padding:20px;background:rgba(12,24,36,.72);backdrop-filter:blur(7px)}
.auth-overlay[hidden]{display:none}
.auth-dialog{width:min(440px,100%);padding:28px;border:1px solid #dce3e9;border-radius:18px;background:#fff;box-shadow:0 24px 80px rgba(0,0,0,.24)}
.auth-dialog h2{margin:0 0 6px;font-size:25px}.auth-dialog p{margin:0 0 18px;color:#657487;font-size:14px}
.auth-choices{display:grid;grid-template-columns:1fr 1fr;gap:10px}.auth-choices button{min-height:60px;margin:0}
.auth-form{margin-top:16px}.auth-form[hidden],.auth-error[hidden]{display:none}
.auth-form input{margin-bottom:10px}.auth-form button{margin-right:6px}
.auth-actions{display:flex;gap:8px;flex-wrap:wrap}.auth-error{margin-top:12px;color:#a33d2b;font-size:13px;overflow-wrap:anywhere}
.auth-account-switch{margin-top:12px!important;font-size:12px!important}

/* Responsive research workspace and compact empty-results state. */
html,body{min-width:320px;min-height:100%;}
main{width:100%;max-width:1600px;margin-inline:auto;padding:clamp(12px,2vw,24px);}
#research.page{min-width:0;padding-top:clamp(8px,1.2vw,16px);}
.research-dashboard{
  width:100%;height:clamp(560px,calc(100vh - 220px),840px);min-height:560px;max-height:none;
  grid-template-columns:minmax(0,.9fr) minmax(0,1.1fr);
  grid-template-rows:auto minmax(280px,1fr);gap:clamp(10px,1.3vw,16px);
}
.research-controls,.live-card,.output-card{min-width:0;}
.output-card{min-height:0;overflow:hidden;}
.output-card .table-wrap{
  width:100%;max-width:100%;min-width:0;min-height:240px;max-height:min(58vh,620px);
  flex:1 1 auto;overscroll-behavior:contain;
}
.output-card .table-wrap.empty-output{display:block;overflow:hidden;}
.output-card table{min-width:1180px;width:100%;table-layout:auto;}
.output-card th,.output-card td{max-width:260px;overflow-wrap:anywhere;}
.output-card td pre{min-width:0;max-width:300px;}
.results-empty{
  width:100%;height:100%;min-height:240px;box-sizing:border-box;
  display:grid;place-content:center;justify-items:center;
  gap:clamp(6px,1vh,12px);padding:clamp(14px,2vw,28px);
}
.results-empty-mark{
  width:clamp(42px,5vw,64px);height:clamp(42px,5vw,64px);
  padding:clamp(8px,1vw,12px);gap:clamp(3px,.5vw,6px);
}
.results-empty-mark span{width:clamp(4px,.55vw,7px);}
.results-empty-mark span:nth-child(1){height:36%;}
.results-empty-mark span:nth-child(2){height:68%;}
.results-empty-mark span:nth-child(3){height:48%;}
.results-empty-copy{width:min(100%,420px);}
.results-empty-copy strong{font-size:clamp(15px,1.35vw,19px);}
.results-empty-copy p{font-size:clamp(11px,1vw,13px);}
.results-empty-tags{max-width:100%;}
.live-card,.output-card{min-height:0;}
@media(max-height:760px) and (min-width:981px){
  .research-dashboard{height:auto;min-height:0;grid-template-rows:auto minmax(300px,45vh);}
  .output-card{min-height:300px;}
  .output-card .table-wrap{min-height:220px;max-height:48vh;}
}
@media(max-width:1100px) and (min-width:981px){
  .research-dashboard{grid-template-columns:minmax(0,.88fr) minmax(0,1.12fr);}
  .research-controls{padding:11px;}
  .research-controls .research-top{grid-template-columns:minmax(0,1.4fr) minmax(130px,1fr);}
  .output-card .table-wrap{max-height:52vh;}
}
@media(max-width:980px){
  .research-dashboard{
    height:auto;min-height:0;max-height:none;
    grid-template-columns:minmax(0,1fr);grid-template-rows:auto auto auto;
    grid-template-areas:"controls" "output" "live";gap:12px;
  }
  .research-controls{grid-area:controls;}
  .output-card{grid-area:output;min-height:340px;}
  .output-card .table-wrap{min-height:250px;max-height:60vh;}
  .output-card .table-wrap.empty-output{height:auto;min-height:250px;}
  .results-empty{min-height:250px;}
  .live-card{grid-area:live;min-height:clamp(340px,58vw,520px);}
  .live-screen{min-height:clamp(250px,48vw,420px);}
}
@media(max-width:600px){
  main{padding:12px;}
  header{gap:12px;}
  .research-dashboard{gap:10px;}
  .research-controls,.output-card,.live-card{padding:12px;}
  .output-card{min-height:320px;}
  .output-card .table-wrap{min-height:230px;max-height:65vh;}
  .output-card .table-wrap.empty-output{min-height:230px;}
  .results-empty{min-height:230px;gap:7px;padding:14px 12px;}
  .results-empty-mark{width:46px;height:46px;}
  .results-empty-copy strong{font-size:16px;}
  .results-empty-tags span{font-size:9px;padding:3px 6px;}
  .live-card{min-height:360px;}
  .live-screen{min-height:260px;}
}

</style><link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css"></head><body><main>
<div id="auth-gate" class="auth-overlay" role="dialog" aria-modal="true" aria-labelledby="auth-title">
  <div class="auth-dialog">
    <h2 id="auth-title">Welcome to GEOFF</h2>
    <p id="auth-intro">Choose how you want to start. Guests get a private browser session; users can sign in or create an account.</p>
    <div id="auth-choices" class="auth-choices"><button id="auth-guest" class="primary" type="button">Continue as guest</button><button id="auth-user" type="button">User sign in</button></div>
    <div id="auth-form" class="auth-form" hidden>
      <label for="auth-username">Username</label><input id="auth-username" autocomplete="username" maxlength="32" placeholder="3–32 letters, numbers, dots, dashes, or underscores">
      <label for="auth-password">Password</label><input id="auth-password" type="password" autocomplete="current-password" maxlength="128" placeholder="At least 10 characters to create an account">
      <div id="auth-error" class="auth-error" role="alert" hidden></div>
      <div class="auth-actions"><button id="auth-submit" class="primary" type="button">Sign in</button><button id="auth-register" type="button">Create account</button><button id="auth-back" type="button">Back</button></div>
      <p class="auth-account-switch">Accounts are stored on this GEOFF server. No email verification is configured.</p>
    </div>
  </div>
</div>
<header><div class="brand"><h1>GEOFF</h1><span class="version">v1.2</span></div><nav><button class="tab active" data-page="research">Research</button><button class="tab" data-page="results">Results</button><button class="tab" data-page="heatmap">Heatmap</button><button class="tab" data-page="accounts">Accounts</button><button class="tab" data-page="settings">Settings</button></nav></header>
<section id="research" class="page active">
<h2>Research</h2><p class="muted">Choose a platform and keywords. GEOFF searches, finds contextual terms, then analyzes posts with profile, image, and Reddit comment context where available.</p>
<div class="research-dashboard"><div class="research-left"><div class="card research-controls"><div class="grid research-top"><div><label for="keywords">Keywords</label><textarea id="keywords" placeholder="One keyword or phrase per line"></textarea></div><div><label for="platform">Social media</label><select id="platform"><option value="bluesky">Bluesky</option><option value="reddit">Reddit</option><option value="x" disabled>X · Coming soon</option></select><p class="hint">Bluesky and Reddit research are available. X is coming soon.</p><button type="button" id="open-x-accounts" disabled>Configure X account · Coming soon</button></div></div>
<div class="grid"><div><label for="seed-limit">Initial results per keyword</label><input id="seed-limit" type="number" min="1" max="10" value="3"><p class="hint">How many posts to collect for each keyword before contextual keyword expansion.</p></div>
<div><label for="final-limit">Maximum posts in final analysis</label><input id="final-limit" type="number" min="1" max="30" value="10"><p class="hint">Caps the posts collected for the expanded search and sent through analysis.</p></div><div><label for="comment-limit">Comments per post</label><input id="comment-limit" type="number" min="0" max="20" value="8"><p class="hint">For Reddit and Bluesky. Set to 0 to skip comment collection.</p></div></div>
<button class="primary" id="start-run">Start research run</button><div id="run-status" class="run-status" data-state="idle" role="status" aria-live="polite"><div class="run-status-top"><div class="run-status-indicator"><span id="run-status-spinner" class="run-spinner"></span><span id="run-status-symbol" class="run-symbol"></span></div><div class="run-status-copy"><strong id="run-status-title">Ready to research</strong><div id="run-status-detail">Choose a platform and enter keywords to begin.</div></div><span id="run-status-percent" class="run-percent">0%</span></div><div class="run-progress-track"><div id="run-progress-bar" class="run-progress-bar"></div></div><button id="run-results-link" type="button" hidden>View results</button></div><div class="queue-card"><div class="queue-head"><strong>Research queue</strong><span id="queue-session" class="queue-session">Loading session\u2026</span></div><div class="queue-name-form"><input id="session-name" maxlength="32" aria-label="Session display name" placeholder="Name this session"><button id="save-session-name" type="button">Save name</button><button id="switch-login" type="button">Switch login</button></div><div id="queue-list" class="queue-list"><div class="queue-empty">Loading queue\u2026</div></div></div></div>
<div class="card live-card"><div class="live-heading"><div><h2>Live Playwright Activity</h2><p id="live-state" class="hint">Connecting to the browser stream\u2026</p></div><span class="live-badge">15 FPS target</span></div><div class="live-screen" id="live-screen">
<img id="live-image" alt="Live view of Playwright activity">
<div id="live-empty">The browser view appears while GEOFF is browsing.</div>
<div id="live-analysis" class="analysis-animation" aria-live="polite">
  <div class="analysis-visual" aria-hidden="true">
    <div class="analysis-orbit orbit-one"><i></i><i></i></div>
    <div class="analysis-orbit orbit-two"><i></i><i></i></div>
    <div class="analysis-core">G</div>
    <div class="analysis-scan"></div>
  </div>
  <div class="analysis-copy">
    <span class="analysis-kicker">VT ARC \u00b7 DEEPSEEK</span>
    <strong id="analysis-title">Analyzing collected posts</strong>
    <p id="analysis-detail">Reviewing post intent, author context, available images, and Reddit comments.</p>
    <div class="analysis-meter"><span id="analysis-meter-fill"></span></div>
    <small id="analysis-meter-label">Preparing analysis</small>
  </div>
</div>
</div><section id="live-troubleshoot" class="live-troubleshoot" hidden aria-live="polite"><strong id="live-troubleshoot-title">Playwright needs your input</strong><p id="live-troubleshoot-detail"></p><p class="hint">The run is paused and the browser stays open. Enable controls, click the preview, and enter text or use the keys below. GEOFF will retry the failed step after you choose Retry. Verification remains manual.</p><button id="enable-live-controls" type="button">Enable browser controls</button><div id="live-control-tools" hidden><label for="live-control-text">Text to type into the Playwright page</label><input id="live-control-text" type="password" autocomplete="off" placeholder="Text stays masked here"><button id="send-live-text" type="button">Type into browser</button><button type="button" data-live-key="Enter">Enter</button><button type="button" data-live-key="Tab">Tab</button><button type="button" data-live-key="Escape">Escape</button><p class="hint">Click the visible preview at the target location. Text is sent only after you press “Type into browser”.</p></div><button id="retry-live-step" class="primary" type="button">Retry this step</button><button id="stop-live-step" type="button">Stop this run</button><span id="live-control-message" class="message"></span></section></div></div></section><section id="results" class="page"><h2>Research results</h2><div class="card output-card"><h2>Research results</h2><button id="download-csv" disabled>Download CSV</button><div id="output" class="table-wrap"><div class="results-empty" role="status"><div class="results-empty-mark" aria-hidden="true"><span></span><span></span><span></span></div><div class="results-empty-copy"><span class="results-empty-kicker">RESEARCH OUTPUT</span><strong>Your results will appear here</strong><p>Start a research run to see analyzed posts, author context, and location findings.</p><div class="results-empty-tags"><span>Post intent</span><span>Author bio</span><span>Location</span><span>Images</span><span>Reddit comments</span></div></div></div></div></div></section><section id="heatmap" class="page"><h2>Geographic heatmap</h2><p class="muted">Map posts with geography or coordinates. Existing latitude/longitude values are used as-is; GEOFF estimates approximate coordinates only for rows that do not already have them.</p><div class="card"><div class="grid"><div><label for="heatmap-file-a">Dataset A</label><input class="heatmap-file-input" id="heatmap-file-a" type="file" accept=".csv,text/csv" multiple><div class="heatmap-file-picker"><button type="button" id="heatmap-add-a">Add files</button><span id="heatmap-source-a">Current research results</span></div></div><div><label for="heatmap-file-b">Dataset B</label><input class="heatmap-file-input" id="heatmap-file-b" type="file" accept=".csv,text/csv" multiple><div class="heatmap-file-picker"><button type="button" id="heatmap-add-b">Add files</button><span id="heatmap-source-b">Optional comparison dataset</span></div></div></div><p class="hint">Upload CSVs with geography values or latitude/longitude columns. Rows with coordinates bypass model lookup; generated coordinates are included in GEOFF's run export.</p><button id="generate-heatmap" class="primary" type="button">Generate heatmap</button><span id="heatmap-status" class="message" role="status"></span></div><div class="card"><div id="heatmap-map" role="application" aria-label="Interactive global heatmap"></div><div id="heatmap-legend"><span class="legend-chip high"></span>Dataset A <span class="legend-chip mid"></span>Dataset B <span class="legend-chip both"></span>Both · Circle size shows area; line style shows confidence</div><div id="heatmap-summary" class="hint">Generate a heatmap to view geographic distribution.</div></div></section><section id="accounts" class="page"><h2>Accounts</h2><p class="muted">Manage the social accounts GEOFF can use for research.</p><div class="account-subtabs"><button type="button" class="account-subtab active" data-account="account-bluesky">Bluesky</button><button type="button" class="account-subtab" data-account="account-reddit">Reddit</button><button type="button" class="account-subtab" data-account="account-x" disabled>X · Coming soon</button></div><div id="account-bluesky" class="account-panel active"><h3>Bluesky</h3><p class="muted">Choose the shared GEOFF default account or save private Bluesky app-password accounts to your user login. Passwords are encrypted on this server and never sent back to the browser.</p>
<div class="card"><label for="bsky-select">Account used for your research</label><select id="bsky-select"><option value="default">Malik Collier — GEOFF default</option></select><button id="save-bsky-selection" type="button">Use selected account</button><button id="test-selected-bsky" type="button">Test selected account</button><div id="personal-bsky-message" class="message"></div></div>
<div class="card" id="personal-bsky-form"><h3>Add a Bluesky account to your user login</h3><label for="personal-bsky-label">Account label</label><input id="personal-bsky-label" maxlength="48" placeholder="My Bluesky account">
<label for="personal-bsky-handle">Bluesky handle</label><input id="personal-bsky-handle" placeholder="yourname.bsky.social">
<label for="personal-bsky-password">Bluesky app password</label><input id="personal-bsky-password" type="password" autocomplete="new-password" placeholder="App password; hidden after saving">
<button id="add-personal-bsky" class="primary" type="button">Save personal account</button><div id="personal-bsky-list" class="hint"></div></div>
<div class="card"><h3>GEOFF default Bluesky account</h3><p class="hint">Shared default label: Malik Collier. The configured handle and password stay server-side and are managed with the server admin password.</p><label for="handle">Bluesky handle</label><input id="handle" placeholder="Default Bluesky handle">
<label for="bsky-password">Bluesky app password</label><input id="bsky-password" type="password" autocomplete="new-password" placeholder="Leave blank to keep the saved default app password">
<button id="save-bsky">Save default account</button><button class="primary" id="test-bsky">Test default login</button><div id="bsky-message" class="message"></div></div>
</div><div id="account-reddit" class="account-panel"><div class="card"><h3>Reddit browser research</h3><p class="muted">GEOFF uses Playwright to search Reddit’s page, visit public author profiles, open matching posts, and collect up to eight visible comments per post. Search, contextual keyword discovery, expanded search, and sequential post analysis follow the same stages as Bluesky.</p><p class="hint">If Reddit blocks the session or presents a CAPTCHA, the run stops and reports it; it does not bypass restrictions.</p></div>
<div class="card"><h3>Reddit account for research</h3><label for="reddit-select">Account used for your research</label><select id="reddit-select"><option value="default">GEOFF default Reddit account (not configured)</option></select><button id="save-reddit-selection" type="button">Use selected account</button><button id="test-reddit" type="button">Test selected login</button><div id="reddit-message" class="message"></div></div>
<div class="card" id="personal-reddit-form"><h3>Add a Reddit account to your user login</h3><p class="hint">Saved credentials are encrypted on this GEOFF server and never returned to the browser.</p><label for="personal-reddit-label">Account label</label><input id="personal-reddit-label" maxlength="48" placeholder="My Reddit account"><label for="personal-reddit-username">Reddit username</label><input id="personal-reddit-username" autocomplete="username" maxlength="100"><label for="personal-reddit-password">Reddit password</label><input id="personal-reddit-password" type="password" autocomplete="new-password" maxlength="300"><button id="add-personal-reddit" class="primary" type="button">Save personal account</button><div id="personal-reddit-list" class="hint"></div></div>
<div class="card"><h3>GEOFF default Reddit account</h3><p class="hint">The shared default is set by the server administrator. Its password stays encrypted on the server. Unlock shared settings with the server admin password before saving.</p><label for="reddit-default-username">Reddit username</label><input id="reddit-default-username" autocomplete="username" maxlength="100"><label for="reddit-default-password">Reddit password</label><input id="reddit-default-password" type="password" autocomplete="new-password" placeholder="Leave blank to keep the saved password"><button id="save-reddit-default" type="button">Save default Reddit account</button><div id="reddit-default-message" class="message"></div></div></div><div id="account-x" class="account-panel"><div class="card"><h3>X · Coming soon</h3><p class="muted">X research is temporarily unavailable in this build.</p></div>
<div class="card"><h3>X account for research</h3><label for="x-select">Account used for your research</label><select id="x-select"><option value="default">GEOFF default X account (not configured)</option></select><button id="save-x-selection" type="button">Use selected account</button><button id="test-x" type="button">Test selected login</button><div id="x-message" class="message"></div></div>
<div class="card" id="personal-x-form"><h3>Add an X account to your user login</h3><p class="hint">Saved passwords are encrypted on this GEOFF server and are never returned to the browser.</p><label for="personal-x-label">Account label</label><input id="personal-x-label" maxlength="48" placeholder="My X account"><label for="personal-x-username">X username, email, or phone</label><input id="personal-x-username" autocomplete="username" maxlength="100"><label for="personal-x-password">X password</label><input id="personal-x-password" type="password" autocomplete="new-password" maxlength="300"><button id="add-personal-x" class="primary" type="button">Save personal account</button><div id="personal-x-list" class="hint"></div></div>
<div class="card"><h3>GEOFF default X account</h3><p class="hint">The shared default is managed by the server administrator. Its password is encrypted on the server. Unlock shared settings before saving it.</p><label for="x-default-username">X username, email, or phone</label><input id="x-default-username" autocomplete="username" maxlength="100"><label for="x-default-password">X password</label><input id="x-default-password" type="password" autocomplete="new-password" placeholder="Leave blank to keep the saved password"><button id="save-x-default" type="button">Save default X account</button><button id="test-x-default" type="button">Test default X login</button><div id="x-default-message" class="message"></div></div></div></section>
<section id="settings" class="page"><h2>Model settings</h2><p class="muted">Use VT ARC and DeepSeek-V4.1-Flash for text and image analysis. Model credentials remain encrypted on this server.</p>
<div class="card"><label for="admin-password">Server admin password</label><input id="admin-password" type="password" autocomplete="current-password" placeholder="Enter the admin password configured on the server"><button id="unlock-settings" type="button">Unlock shared settings</button><p class="hint">This protects the shared model token and social account settings. Regular research sessions do not need this password.</p></div>
<div class="card"><label for="url">API address</label><input id="url" value="https://llm-api.arc.vt.edu/api/v1/">
<label for="model">Model name</label><input id="model" value="DeepSeek-V4.1-Flash">
<label for="key">API token</label><input id="key" type="password" placeholder="Leave blank to keep the saved token">
<button id="save-model">Save model settings</button><button class="primary" id="test-model">Test model</button><div id="model-message" class="message"></div></div>
</section>
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script><script src="https://unpkg.com/leaflet.heat@0.2.0/dist/leaflet-heat.js"></script><script>
const $=id=>document.getElementById(id);
async function api(path,method="GET",body){const o={method,headers:{"Content-Type":"application/json"}};const admin=sessionStorage.getItem("geoffAdminPassword");if(admin)o.headers["X-GEOFF-Admin"]=admin;if(body)o.body=JSON.stringify(body);const r=await fetch(path,o);const raw=await r.text();let d;try{d=JSON.parse(raw)}catch(e){throw Error("Server returned HTTP "+r.status+": "+raw.slice(0,500))}if(!r.ok)throw Error(d.detail||"Request failed");return d}
function msg(id,text,ok=false){
  if(id==="run-status"){
    const box=$("run-status"),raw=String(text||"");
    const parts=raw.split(" \u00b7 "),known=["queued","running","complete","error"];
    let state=known.includes(parts[0])?parts[0]:"idle";
    let stage=known.includes(parts[0])?parts.slice(1).join(" \u00b7 "):raw;
    let title="Ready to research",detail=stage||"Choose a platform and enter keywords to begin.",progress=0;
    if(state==="queued"||/starting|connecting/i.test(raw)){
      state="queued";title="Preparing your research";
      detail="Opening the selected platform and preparing the keyword search.";progress=4;
    }else if(state==="complete"){
      title="Research complete";detail="Your results are ready. Open the Results tab to review them.";progress=100;
    }else if(state==="error"||/could not|failed|error|enter at least/i.test(raw)){
      state="error";title="Research stopped";detail="Something went wrong. Open the Results tab to see the error details.";progress=0;
    }else if(state==="running"){
      title="Research in progress";detail=stage||"Working through the research steps.";progress=18;
      if(stage.includes("initial keywords")){
        title="Searching starting keywords";detail="Collecting relevant public "+($("platform")?.value||"social media")+" posts.";progress=14;
      }else if(stage.includes("contextual keywords")){
        title="Finding related search terms";detail="DeepSeek is finding useful context in the first posts.";progress=30;
      }else if(stage.includes("original and contextual")){
        title="Searching expanded keywords";detail="Searching with your original and contextual keywords.";progress=43;
      }else{
        const post=stage.match(/Analyzing post (\\d+) of (\\d+)/i);
        const batch=stage.match(/Analyzing (\\d+) posts sequentially/i);
        if(post){
          const current=Number(post[1]),total=Math.max(1,Number(post[2]));
          title="Analyzing post "+current+" of "+total;
          detail="Reviewing intent, author bio, location evidence, images, and available Reddit comment themes.";
          progress=52+43*current/total;
        }else if(batch){
          const total=Number(batch[1]);
          title="Preparing post analysis";
          detail=total?"DeepSeek will analyze "+total+" posts one at a time.":"No matching posts were found.";
          progress=52;
        }
      }
    }
    box.dataset.state=state;
    $("run-status-title").textContent=title;
    $("run-status-detail").textContent=detail;
    $("run-progress-bar").style.width=Math.max(0,Math.min(100,progress))+"%";
    $("run-status-percent").textContent=Math.round(progress)+"%";
    const resultLink=$("run-results-link");
    resultLink.hidden=state!=="complete"&&state!=="error";
    resultLink.textContent=state==="error"?"View error details":"View results";
    const busy=state==="queued"||state==="running";
    $("run-status-spinner").style.display=busy?"block":"none";
    $("run-status-symbol").style.display=busy?"none":"grid";
    $("run-status-symbol").textContent=state==="complete"?"\u2713":state==="error"?"!":"";
    return;
  }
  $(id).textContent=text;
  $(id).className="message"+(ok?" ok":"");
}
document.querySelectorAll(".tab").forEach(b=>b.onclick=()=>{document.querySelectorAll(".tab,.page").forEach(x=>x.classList.remove("active"));b.classList.add("active");$(b.dataset.page).classList.add("active");if(b.dataset.page==="heatmap"&&heatmapMap)setTimeout(()=>heatmapMap.invalidateSize(),80);if(b.dataset.page==="results")$("output").style.maxHeight="calc(100vh - 250px)"});document.querySelectorAll(".account-subtab").forEach(b=>b.onclick=()=>{document.querySelectorAll(".account-subtab,.account-panel").forEach(x=>x.classList.remove("active"));b.classList.add("active");$(b.dataset.account).classList.add("active")});
$("run-results-link").onclick=()=>document.querySelector('.tab[data-page="results"]')?.click();
$("open-x-accounts").onclick=()=>{document.querySelector('.tab[data-page="accounts"]')?.click();document.querySelectorAll(".account-subtab,.account-panel").forEach(x=>x.classList.remove("active"));document.querySelector('.account-subtab[data-account="account-x"]')?.classList.add("active");$("account-x").classList.add("active")};
async function load(){try{let m=await api("/api/model");$("url").value=m.base_url||$("url").value;$("model").value=m.model||$("model").value;if(m.has_key)$("key").placeholder="Saved token; leave blank to keep it";let b=await api("/api/bluesky/account");$("handle").value=b.handle||"";if(b.has_password)$("bsky-password").placeholder="Saved app password; leave blank to keep it";let rd=await api("/api/reddit/default-account");$("reddit-default-username").value=rd.username||"";if(rd.has_password)$("reddit-default-password").placeholder="Saved password; leave blank to keep it";let xd=await api("/api/x/default-account");$("x-default-username").value=xd.username||"";if(xd.has_password)$("x-default-password").placeholder="Saved password; leave blank to keep it"}catch(e){throw e}}
async function saveProfileSettings(){if(currentSessionMode==="pending")return;const prefs={seed_limit:Number($("seed-limit").value),final_limit:Number($("final-limit").value),comment_limit:Number($("comment-limit").value),platform:$("platform").value,bsky_account_id:$("bsky-select").value||"default",reddit_account_id:$("reddit-select").value||"default",x_account_id:$("x-select").value||"default",queue_name:currentSessionName};try{await api("/api/profile/preferences","PUT",prefs)}catch(e){msg(prefs.platform==="reddit"?"reddit-message":prefs.platform==="x"?"x-message":"personal-bsky-message",e.message)}}
async function loadProfileSettings(){try{const p=await api("/api/profile/preferences");$("seed-limit").value=p.seed_limit||3;$("final-limit").value=p.final_limit||10;$("comment-limit").value=p.comment_limit??8;$("platform").value=p.platform||"bluesky";if(p.queue_name){currentSessionName=p.queue_name;if(document.activeElement!==$("session-name"))$("session-name").value=p.queue_name}const data=await api("/api/bluesky/accounts");const accounts=data.accounts||[];$("bsky-select").innerHTML=accounts.map(a=>'<option value="'+esc(a.id)+'">'+esc(a.label)+(a.handle?' · '+esc(a.handle):'')+'</option>').join("");if(!accounts.length)$("bsky-select").innerHTML='<option value="default">Malik Collier — GEOFF default (not configured)</option>';$("bsky-select").value=accounts.some(a=>a.id===p.bsky_account_id)?p.bsky_account_id:(accounts[0]?.id||"default");$("personal-bsky-form").hidden=currentSessionMode!=="user";renderPersonalAccounts(accounts);const rd=await api("/api/reddit/accounts");const raccounts=rd.accounts||[];$("reddit-select").innerHTML=raccounts.map(a=>'<option value="'+esc(a.id)+'">'+esc(a.label)+(a.username?' · '+esc(a.username):'')+'</option>').join("");if(!raccounts.length)$("reddit-select").innerHTML='<option value="default">GEOFF default Reddit account (not configured)</option>';$("reddit-select").value=raccounts.some(a=>a.id===p.reddit_account_id)?p.reddit_account_id:(raccounts[0]?.id||"default");$("personal-reddit-form").hidden=currentSessionMode!=="user";renderPersonalRedditAccounts(raccounts);const xd=await api("/api/x/accounts");if(sessionStorage.getItem("geoffAdminPassword")){try{const sharedX=await api("/api/x/default-account");$("x-default-username").value=sharedX.username||"";if(sharedX.has_password)$("x-default-password").placeholder="Saved password; leave blank to keep it"}catch(e){}}const xaccounts=xd.accounts||[];$("x-select").innerHTML=xaccounts.map(a=>'<option value="'+esc(a.id)+'">'+esc(a.label)+(a.username?' · '+esc(a.username):'')+'</option>').join("");if(!xaccounts.length)$("x-select").innerHTML='<option value="default">GEOFF default X account (not configured)</option>';$("x-select").value=xaccounts.some(a=>a.id===p.x_account_id)?p.x_account_id:(xaccounts[0]?.id||"default");$("personal-x-form").hidden=currentSessionMode!=="user";renderPersonalXAccounts(xaccounts)}catch(e){msg("personal-bsky-message",e.message)}}
function renderPersonalRedditAccounts(accounts){const own=accounts.filter(a=>!a.is_default);$("personal-reddit-list").innerHTML=own.length?"Saved to your user login: "+own.map(a=>'<span>'+esc(a.label)+" ("+esc(a.username)+') <button type="button" data-delete-reddit="'+esc(a.id)+'">Remove</button></span>').join(" · "):"No personal Reddit accounts saved yet.";document.querySelectorAll("[data-delete-reddit]").forEach(b=>b.onclick=async()=>{if(!confirm("Remove this saved Reddit account?"))return;try{await api("/api/reddit/accounts/"+encodeURIComponent(b.dataset.deleteReddit),"DELETE");await loadProfileSettings();msg("reddit-message","Saved Reddit account removed.",true)}catch(e){msg("reddit-message",e.message)}})}
function renderPersonalXAccounts(accounts){const own=accounts.filter(a=>!a.is_default);$("personal-x-list").innerHTML=own.length?"Saved to your user login: "+own.map(a=>'<span>'+esc(a.label)+" ("+esc(a.username)+') <button type="button" data-delete-x="'+esc(a.id)+'">Remove</button></span>').join(" · "):"No personal X accounts saved yet.";document.querySelectorAll("[data-delete-x]").forEach(b=>b.onclick=async()=>{if(!confirm("Remove this saved X account?"))return;try{await api("/api/x/accounts/"+encodeURIComponent(b.dataset.deleteX),"DELETE");await loadProfileSettings();msg("x-message","Saved X account removed.",true)}catch(e){msg("x-message",e.message)}})}

function renderPersonalAccounts(accounts){const own=accounts.filter(a=>!a.is_default);$("personal-bsky-list").innerHTML=own.length?"Saved to your user login: "+own.map(a=>'<span>'+esc(a.label)+" ("+esc(a.handle)+') <button type="button" data-delete-bsky="'+esc(a.id)+'">Remove</button></span>').join(" · "):"No personal Bluesky accounts saved yet.";document.querySelectorAll("[data-delete-bsky]").forEach(b=>b.onclick=async()=>{if(!confirm("Remove this saved Bluesky account?"))return;try{await api("/api/bluesky/accounts/"+encodeURIComponent(b.dataset.deleteBsky),"DELETE");await loadProfileSettings();msg("personal-bsky-message","Saved account removed.",true)}catch(e){msg("personal-bsky-message",e.message)}})}
$("save-model").onclick=async()=>{try{await api("/api/model","PUT",{base_url:$("url").value,model:$("model").value,api_key:$("key").value||null});$("key").value="";msg("model-message","Model settings saved.",true)}catch(e){msg("model-message",e.message)}};
$("test-model").onclick=async()=>{msg("model-message","Sending test\u2026");try{let r=await api("/api/model/test","POST",{});msg("model-message","Connected: "+r.reply,true)}catch(e){msg("model-message",e.message)}};
$("save-bsky").onclick=async()=>{try{await api("/api/bluesky/account","PUT",{handle:$("handle").value,app_password:$("bsky-password").value||null});$("bsky-password").value="";msg("bsky-message","Bluesky account saved.",true)}catch(e){msg("bsky-message",e.message)}};
$("test-bsky").onclick=async()=>{msg("bsky-message","Opening Bluesky with Playwright\u2026");try{let r=await api("/api/bluesky/test","POST",{});msg("bsky-message",r.message,!!r.ok)}catch(e){msg("bsky-message",e.message)}};
$("save-x-default").onclick=async()=>{try{await api("/api/x/default-account","PUT",{username:$("x-default-username").value,password:$("x-default-password").value||null});$("x-default-password").value="";msg("x-default-message","Default X account saved. Password remains encrypted and hidden.",true);await loadProfileSettings()}catch(e){msg("x-default-message",e.message)}};
$("save-x-selection").onclick=async()=>{await saveProfileSettings();msg("x-message","Research account preference saved.",true)};
$("test-x").onclick=async()=>{try{msg("x-message","Testing the selected X login in Playwright…");const result=await api("/api/x/accounts/"+encodeURIComponent($("x-select").value||"default")+"/test","POST",{});msg("x-message",result.message,!!result.ok)}catch(e){msg("x-message",e.message)}};
$("test-x-default").onclick=async()=>{try{msg("x-default-message","Testing the GEOFF default X login in Playwright…");const result=await api("/api/x/accounts/default/test","POST",{});msg("x-default-message",result.message,!!result.ok)}catch(e){msg("x-default-message",e.message)}};
$("add-personal-x").onclick=async()=>{try{const username=$("personal-x-username").value.trim();const result=await api("/api/x/accounts","POST",{label:$("personal-x-label").value.trim()||username,username,password:$("personal-x-password").value||null});$("personal-x-password").value="";$("personal-x-label").value="";$("personal-x-username").value="";await loadProfileSettings();$("x-select").value=result.id;await saveProfileSettings();msg("x-message","Encrypted X account saved to your user login.",true)}catch(e){msg("x-message",e.message)}};

$("save-reddit-default").onclick=async()=>{try{await api("/api/reddit/default-account","PUT",{username:$("reddit-default-username").value,password:$("reddit-default-password").value||null});$("reddit-default-password").value="";msg("reddit-default-message","Default Reddit account saved. Password remains encrypted and hidden.",true);await loadProfileSettings()}catch(e){msg("reddit-default-message",e.message)}};
$("save-reddit-selection").onclick=async()=>{await saveProfileSettings();msg("reddit-message","Research account preference saved.",true)};
$("test-reddit").onclick=async()=>{try{msg("reddit-message","Testing the selected Reddit login in Playwright…");const result=await api("/api/reddit/accounts/"+encodeURIComponent($("reddit-select").value||"default")+"/test","POST",{});msg("reddit-message",result.message,!!result.ok)}catch(e){msg("reddit-message",e.message)}};
$("add-personal-reddit").onclick=async()=>{try{const username=$("personal-reddit-username").value.trim();const result=await api("/api/reddit/accounts","POST",{label:$("personal-reddit-label").value.trim()||username,username,password:$("personal-reddit-password").value||null});$("personal-reddit-password").value="";$("personal-reddit-label").value="";$("personal-reddit-username").value="";await loadProfileSettings();$("reddit-select").value=result.id;await saveProfileSettings();msg("reddit-message","Encrypted Reddit account saved to your user login.",true)}catch(e){msg("reddit-message",e.message)}};
let currentSessionName="";
let currentSessionMode="pending";
async function initSession(){
  try{
    const session=await api("/api/session");
    currentSessionName=session.display_name||"";
    currentSessionMode=session.mode||"pending";
    const gate=$("auth-gate");
    gate.hidden=currentSessionMode!=="pending";
    if(currentSessionMode!=="pending"){await loadProfileSettings();await refreshQueue();}
  }catch(e){$("auth-gate").hidden=false;}
}
function showAuthForm(){$("auth-choices").hidden=true;$("auth-form").hidden=false;$("auth-error").hidden=true;$("auth-username").focus();}
function authError(message){$("auth-error").textContent=message;$("auth-error").hidden=false;}
$("auth-guest").onclick=async()=>{try{await api("/api/auth/guest","POST",{});await initSession()}catch(e){authError(e.message)}};
$("auth-user").onclick=showAuthForm;
$("auth-back").onclick=()=>{$("auth-form").hidden=true;$("auth-choices").hidden=false;$("auth-error").hidden=true};
$("auth-submit").onclick=async()=>{
  try{await api("/api/auth/login","POST",{username:$("auth-username").value,password:$("auth-password").value});$("auth-password").value="";await initSession()}
  catch(e){authError(e.message)}
};
$("auth-register").onclick=async()=>{
  try{await api("/api/auth/register","POST",{username:$("auth-username").value,password:$("auth-password").value});$("auth-password").value="";await initSession()}
  catch(e){authError(e.message)}
};
$("switch-login").onclick=async()=>{
  try{await api("/api/auth/switch","POST",{});$("auth-choices").hidden=false;$("auth-form").hidden=true;$("auth-gate").hidden=false;await initSession()}
  catch(e){alert(e.message)}
};
function renderQueue(data){
  currentSessionName=data.display_name||"";
  $("queue-session").textContent=(currentSessionMode==="user"?"User session \u00b7 ":"Guest session \u00b7 ")+currentSessionName;
  if(document.activeElement!==$("session-name"))$("session-name").value=currentSessionName;
  const items=data.items||[];
  if(!items.length){$("queue-list").innerHTML='<div class="queue-empty">No active research runs. Your run will appear here.</div>';return}
  $("queue-list").innerHTML=items.map((x,i)=>'<div class="queue-item"><b>'+esc(x.display_name)+(x.own?' \u00b7 you':'')+'</b><span>'+esc(x.status==="running"?"In progress":"Waiting")+'</span><span>'+esc(x.status==="running"?"Now":"#"+(x.position||i+1))+'</span>'+(x.own&&x.id?'<button type="button" data-resume="'+esc(x.id)+'">View</button><button type="button" data-cancel-run="'+esc(x.id)+'">End</button>':'')+'</div>').join("");
  document.querySelectorAll("[data-resume]").forEach(b=>b.onclick=()=>poll(b.dataset.resume));
  document.querySelectorAll("[data-cancel-run]").forEach(b=>b.onclick=async()=>{b.disabled=true;try{await api("/api/runs/"+encodeURIComponent(b.dataset.cancelRun)+"/cancel","POST",{});await refreshQueue()}catch(e){b.disabled=false;alert(e.message)}});
}
async function refreshQueue(){if(currentSessionMode==="pending")return;try{renderQueue(await api("/api/queue"))}catch(e){}}
// Session initialization is handled above before queue data is loaded.
$("save-session-name").onclick=async()=>{try{let d=await api("/api/session","PUT",{display_name:$("session-name").value});currentSessionName=d.display_name;await saveProfileSettings();await refreshQueue()}catch(e){alert(e.message)}};
$("seed-limit").onchange=saveProfileSettings;$("final-limit").onchange=saveProfileSettings;$("comment-limit").onchange=saveProfileSettings;$("platform").onchange=saveProfileSettings;
$("save-bsky-selection").onclick=async()=>{await saveProfileSettings();msg("personal-bsky-message","Research account preference saved.",true)};
$("add-personal-bsky").onclick=async()=>{try{const result=await api("/api/bluesky/accounts","POST",{label:$("personal-bsky-label").value||$("personal-bsky-handle").value,handle:$("personal-bsky-handle").value,app_password:$("personal-bsky-password").value||null});$("personal-bsky-password").value="";$("personal-bsky-label").value="";$("personal-bsky-handle").value="";await loadProfileSettings();$("bsky-select").value=result.id;await saveProfileSettings();msg("personal-bsky-message","Encrypted Bluesky account saved to your user login.",true)}catch(e){msg("personal-bsky-message",e.message)}};
$("test-selected-bsky").onclick=async()=>{try{msg("personal-bsky-message","Opening the selected account with Playwright…");const result=await api("/api/bluesky/accounts/"+encodeURIComponent($("bsky-select").value)+"/test","POST",{});msg("personal-bsky-message",result.message,!!result.ok)}catch(e){msg("personal-bsky-message",e.message)}};
$("start-run").onclick=async()=>{let keywords=$("keywords").value.trim();if(!keywords){msg("run-status","Enter at least one keyword.");return}try{await saveProfileSettings();let r=await api("/api/runs","POST",{keywords,platform:$("platform").value,session_name:currentSessionName,seed_limit:Number($("seed-limit").value),final_limit:Number($("final-limit").value),comment_limit:Number($("comment-limit").value)});await refreshQueue();poll(r.id)}catch(e){msg("run-status",e.message)}};
function esc(v){return String(v??"").replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]))}
const fields=["item_id","platform","author","published_at","url","language","original_text","translated_text","translation_provider","translation_model","queries","geography","latitude","longitude","coordinate_scale","coordinate_radius_km","coordinate_confidence","coordinate_source","coordinate_status","run_id","is_new"];
function showEmptyResults(title,detail){
  $("output").classList.add("empty-output");
  $("output").innerHTML='<div class="results-empty" role="status"><div class="results-empty-mark" aria-hidden="true"><span></span><span></span><span></span></div><div class="results-empty-copy"><span class="results-empty-kicker">RESEARCH OUTPUT</span><strong>'+esc(title)+'</strong><p>'+esc(detail)+'</p><div class="results-empty-tags"><span>Post intent</span><span>Author bio</span><span>Location</span><span>Images</span><span>Reddit comments</span></div></div></div>';
}
let heatmapRecords=[];
let heatmapCsvA=[],heatmapCsvB=[],heatmapFilesA=[],heatmapFilesB=[];
async function loadHeatmapCsv(event,key){
 const input=event.target,files=[...input.files];if(!files.length)return;
 try{
  const rows=(await Promise.all(files.map(async file=>parseHeatmapCsv(await file.text())))).flat();
  const dataset=key==="a"?heatmapCsvA:heatmapCsvB;
  const names=key==="a"?heatmapFilesA:heatmapFilesB;
  dataset.push(...rows);names.push(...files.map(file=>file.name));
  $("heatmap-source-"+key).textContent=names.length+" file"+(names.length===1?"":"s")+" added · "+dataset.length+" rows";
  $("heatmap-status").textContent="Added "+files.length+" file"+(files.length===1?"":"s")+" to Dataset "+key.toUpperCase()+".";
 }catch(e){$("heatmap-status").textContent=e.message}
 input.value="";
}
$("heatmap-add-a").onclick=()=>$( "heatmap-file-a").click();
$("heatmap-add-b").onclick=()=>$( "heatmap-file-b").click();
$("heatmap-file-a").onchange=e=>loadHeatmapCsv(e,"a");
$("heatmap-file-b").onchange=e=>loadHeatmapCsv(e,"b");
function parseHeatmapCsv(text){
 const rows=[];let row=[],cell="",quoted=false;
 for(let i=0;i<text.length;i++){const c=text[i];if(quoted){if(c==='"'&&text[i+1]==='"'){cell+='"';i++}else if(c==='"')quoted=false;else cell+=c}else if(c==='"')quoted=true;else if(c===","){row.push(cell);cell=""}else if(c==="\n"){row.push(cell);rows.push(row);row=[];cell=""}else if(c!=="\r")cell+=c}
 if(cell||row.length){row.push(cell);rows.push(row)}
 const headers=(rows.shift()||[]).map(x=>x.trim().toLowerCase());
 const placeFields=["geography","location_label","inferred_location","author_location"],hasPlace=placeFields.some(name=>headers.includes(name)),latIndex=headers.indexOf("latitude"),lonIndex=headers.indexOf("longitude");
 if(!hasPlace&&(latIndex<0||lonIndex<0))throw Error("CSV must include a geography/location column or both latitude and longitude columns.");
 return rows.map(r=>Object.fromEntries(headers.map((h,j)=>[h,r[j]||""]))).filter(row=>placeFields.some(name=>String(row[name]||"").trim())||validHeatmapCoordinates(row.latitude,row.longitude));
}
function validHeatmapCoordinates(latitude,longitude){const lat=Number(latitude),lon=Number(longitude);return String(latitude??"").trim()!==""&&String(longitude??"").trim()!==""&&Number.isFinite(lat)&&Number.isFinite(lon)&&lat>=-90&&lat<=90&&lon>=-180&&lon<=180}
let heatmapMap=null,heatmapAreas=null;
function renderHeatmap(points){
 if(!heatmapMap){
  heatmapMap=L.map("heatmap-map",{worldCopyJump:true}).setView([18,0],2);
  L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png",{maxZoom:18,attribution:'&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>'}).addTo(heatmapMap);
  heatmapAreas=L.layerGroup().addTo(heatmapMap);
 }
 heatmapAreas.clearLayers();
 for(const p of points){
  const confidence=Math.max(0,Math.min(1,Number(p.confidence)||.5)),radiusKm=Math.max(1,Math.min(2500,Number(p.radius_km)||25));
  const color=p.aCount&&p.bCount?"#8056b3":p.bCount?"#e28a40":"#168477";
  const sections=[["Dataset A",p.aPosts||[]],["Dataset B",p.bPosts||[]]].filter(x=>x[1].length).map(([name,posts])=>'<strong>'+name+' · '+posts.length+' posts</strong>'+posts.map(post=>{
   const link=post.url&&/^https?:\/\//i.test(post.url)?'<a href="'+esc(post.url)+'" target="_blank" rel="noopener">Open post</a>':"";
   return '<article class="heat-post"><strong>'+esc(post.keyword||"No keyword recorded")+'</strong><small>'+esc(post.author||"")+'</small><p>'+esc(post.text||"No post text in this dataset").slice(0,400)+'</p>'+link+'</article>';
  }).join("")).join("<hr>");
  L.circle([p.lat,p.lon],{radius:radiusKm*1000,color,weight:2,fillColor:color,fillOpacity:.14,dashArray:confidence<.5?"5 5":null})
   .bindPopup('<strong>'+esc(p.location)+'</strong><br>'+esc(p.scale||"Approximate area")+' · '+Math.round(confidence*100)+'% location confidence<br>'+p.aCount+' in A · '+p.bCount+' in B'+sections,{maxWidth:380}).addTo(heatmapAreas);
 }
 if(points.length===1)heatmapMap.setView([points[0].lat,points[0].lon],5);else if(points.length)heatmapMap.fitBounds(L.latLngBounds(points.map(p=>[p.lat,p.lon])).pad(.18),{maxZoom:5});
 setTimeout(()=>heatmapMap.invalidateSize(),80);
 const overlap=points.filter(p=>p.aCount&&p.bCount).length;
 $("heatmap-summary").textContent=points.reduce((n,p)=>n+p.aCount+p.bCount,0)+" posts across "+points.length+" locations · "+overlap+" shared locations. Teal is A, orange is B, purple marks overlap. Click an area for its posts.";
}
$("generate-heatmap").onclick=async()=>{
 try{
  const currentRows=heatmapRecords.map(x=>{x.row.location_confidence=x.details?.location_confidence;return x.row});
  const datasets={a:(heatmapCsvA.length?heatmapCsvA:currentRows),b:heatmapCsvB};
  if(!datasets.a.length&&!datasets.b.length)throw Error("Upload at least one GEOFF CSV or complete a research run.");
  const groups=new Map();
  for(const [key,rows] of Object.entries(datasets))for(const row of rows){
   const geography=String(row.geography||row.location_label||row.inferred_location||row.author_location||"").trim();
   const hasCoordinates=validHeatmapCoordinates(row.latitude,row.longitude);
   if(!geography&&!hasCoordinates)continue;
   const lat=hasCoordinates?Number(row.latitude):null,lon=hasCoordinates?Number(row.longitude):null;
   const groupKey=hasCoordinates?"coord:"+lat.toFixed(6)+","+lon.toFixed(6):"place:"+geography.toLocaleLowerCase();
   if(!groups.has(groupKey))groups.set(groupKey,{location:geography||(lat.toFixed(4)+", "+lon.toFixed(4)),lat,lon,provided:hasCoordinates,a:[],b:[]});
   groups.get(groupKey)[key].push(row);
  }
  if(!groups.size)throw Error("No rows with geography or valid coordinate values were found.");
  const unresolved=[...groups.values()].filter(group=>!group.provided);
  let estimated=[];
  if(unresolved.length){
   $("heatmap-status").textContent="Estimating coordinates for "+unresolved.length+" locations without coordinates…";
   const runId=heatmapCsvA.length?"":String(heatmapRecords[0]?.row?.run_id||"");
   const result=await api("/api/heatmap/coordinates","POST",{locations:[...new Set(unresolved.map(group=>group.location))],run_id:runId||undefined});
   estimated=result.points;
  }
  const estimatedByPlace=new Map(estimated.map(point=>[String(point.location).toLocaleLowerCase(),point]));
  const points=[...groups.values()].flatMap(group=>{
   const sample=group.a[0]||group.b[0]||{};
   const radius=Number(sample.coordinate_radius_km),coordConfidence=Number(sample.coordinate_confidence);
   const point=group.provided?{location:group.location,lat:group.lat,lon:group.lon,scale:sample.coordinate_scale||"provided coordinates",radius_km:radius>0?radius:25,confidence:sample.coordinate_confidence!==""&&Number.isFinite(coordConfidence)?Math.max(0,Math.min(1,coordConfidence)):1}:estimatedByPlace.get(group.location.toLocaleLowerCase());
   if(!point)return [];
   const all=[...group.a,...group.b];
   for(const row of all){if(!validHeatmapCoordinates(row.latitude,row.longitude)){row.latitude=point.lat;row.longitude=point.lon;row.coordinate_scale=point.scale;row.coordinate_radius_km=point.radius_km;row.coordinate_confidence=point.confidence;row.coordinate_source=point.source||""}}
   const confidence=all.reduce((sum,row)=>{
    const authorConfidence={high:.9,medium:.65,low:.4}[String(row.location_confidence||"").toLowerCase()]||1;
    const centerConfidence=Number(row.coordinate_confidence)||Number(point.confidence)||.55;
    return sum+Math.min(authorConfidence,centerConfidence);
   },0)/Math.max(1,all.length);
   const posts=rows=>rows.map(row=>({keyword:row.queries||row.keyword,author:row.author,text:row.original_text||row.text,url:row.url}));
   return [{...point,aCount:group.a.length,bCount:group.b.length,aPosts:posts(group.a),bPosts:posts(group.b),confidence}];
  });
  renderHeatmap(points);$("heatmap-status").textContent="Heatmap generated.";
 }catch(e){$("heatmap-status").textContent=e.message}
};
function showRows(records){
  if(!records.length){showEmptyResults("No posts to display",$("platform").value==="reddit"?"No Reddit posts were collected. GEOFF uses first-search matches if the expanded search returns none. If you saw post cards in the browser, check the run diagnostic for extraction counts.":"Try broadening your keywords or increasing the post limits, then run the search again.");return}
  $("output").classList.remove("empty-output");
  let h="<table><thead><tr>"+fields.map(x=>"<th>"+x+"</th>").join("")+"<th>Analysis details</th></tr></thead><tbody>";
  for(const x of records){
    const r=x.row,d=x.details||{};
    h+="<tr>"+fields.map(k=>"<td>"+esc(r[k])+"</td>").join("")+
      "<td><details><summary>Intent, bio, location, images</summary><pre>"+
      esc(JSON.stringify(d,null,2))+"</pre></details></td></tr>";
  }
  $("output").innerHTML=h+"</tbody></table>";
}


let liveRunActive=false;
let liveCurrentRunId="";
let liveSocket=null;
let liveCurrentStage="";
let liveHasFrame=false;
let liveLastFrameAt=0;
let liveSameSince=0;
let liveFrameSignature="";
let liveViewMode="idle";
let liveFrameHashing=false;
let livePausedForInput=false;
let liveControlsEnabled=false;

function setLiveStatus(mode,message){
  if(liveViewMode===mode && $("live-state").textContent===message)return;
  liveViewMode=mode;
  $("live-state").textContent=message;
}
function resetLiveView(){
  liveHasFrame=false;
  liveLastFrameAt=0;
  liveSameSince=0;
  liveFrameSignature="";
  liveViewMode="";
  const screen=$("live-screen");
  screen.classList.remove("analysis-mode","analysis-done","queue-mode","has-frame");
  screen.style.removeProperty("--live-frame-bg");
  $("live-analysis").style.display="none";
  $("live-image").style.display="none";
  $("live-image").removeAttribute("src");
  delete $("live-image").dataset.frameUrl;
  $("live-empty").style.display="block";
  $("live-state").textContent="Waiting for Playwright activity\u2026";
}
function beginLiveRun(runId){
  resetLiveView();
  liveCurrentRunId=runId;
  liveRunActive=true;
  liveCurrentStage="Waiting in queue";
  if(liveSocket && liveSocket.readyState<2){
    liveSocket.close();
  }else{
    connectLive();
  }
  showQueueAnimation(1);
}
function showQueueAnimation(position){
  const screen=$("live-screen"),wasQueued=screen.classList.contains("queue-mode");
  liveRunActive=true;
  liveCurrentStage="Waiting in queue";
  screen.classList.add("analysis-mode","queue-mode");
  screen.classList.remove("analysis-done");
  $("live-image").style.display="none";
  $("live-empty").style.display="none";
  $("live-analysis").style.display="flex";
  document.querySelector(".analysis-kicker").textContent="WAITING IN SHARED QUEUE";
  $("analysis-title").textContent="Your research is queued";
  $("analysis-detail").textContent="Playwright will open for your run when the current research run is fully complete.";
  $("analysis-meter-label").textContent=position?"Queue position · "+position:"Waiting for your turn";
  if(!wasQueued){$("analysis-meter-fill").style.width="18%";}
  setLiveStatus("queued","Waiting in queue"+(position?" · position "+position:""));
}
function renderAnalysisStage(stage){
  const current=String(stage||"");
  const kicker=document.querySelector(".analysis-kicker");
  let title="Preparing research";
  let detail="Getting the next research step ready.";
  let label="Preparing";
  let progress=5;

  const post=current.match(/Analyzing post (\d+) of (\d+)/i);
  const queue=current.match(/Analyzing (\d+) posts sequentially/i);

  if(post){
    const index=Number(post[1]);
    const total=Math.max(1,Number(post[2]));
    kicker.textContent="WORKFLOW STEP 4 OF 4 \u00b7 POST ANALYSIS";
    title="Analyzing post "+index+" of "+total;
    detail="Reviewing post intent, author bio, location evidence, and available images.";
    label="Post "+index+" of "+total+" \u00b7 workflow step 4 of 4";
    progress=55+45*Math.min(index,total)/total;
  }else if(queue){
    const total=Number(queue[1]);
    kicker.textContent="WORKFLOW STEP 4 OF 4 \u00b7 POST ANALYSIS";
    title="Preparing post-by-post analysis";
    detail="DeepSeek will analyze "+total+" collected posts one at a time.";
    label="Analysis queue \u00b7 "+total+" posts";
    progress=55;
  }else if(/^Searching initial keywords/i.test(current)){
    kicker.textContent="WORKFLOW STEP 1 OF 4";
    title="Searching starting keywords";
    detail="Finding public posts that match your original keywords.";
    label="Step 1 of 4 \u00b7 Initial search";
    progress=12;
  }else if(/^Finding contextual keywords/i.test(current)){
    kicker.textContent="WORKFLOW STEP 2 OF 4";
    title="Finding contextual keywords";
    detail="Using the first posts to identify related terms for a deeper search.";
    label="Step 2 of 4 \u00b7 Context discovery";
    progress=32;
  }else if(/^Searching original and contextual keywords/i.test(current)){
    kicker.textContent="WORKFLOW STEP 3 OF 4";
    title="Searching expanded keywords";
    detail="Searching again with your original keywords and the related terms.";
    label="Step 3 of 4 \u00b7 Expanded search";
    progress=52;
  }else if(current){
    kicker.textContent="RESEARCH WORKFLOW";
    title=current;
    detail="GEOFF is working through this research step.";
    label="Research in progress";
  }else{
    kicker.textContent="RESEARCH WORKFLOW";
  }

  $("analysis-title").textContent=title;
  $("analysis-detail").textContent=detail;
  $("analysis-meter-label").textContent=label;
  $("analysis-meter-fill").style.width=Math.round(progress)+"%";
}

function hideLiveTroubleshoot(){
  livePausedForInput=false;liveControlsEnabled=false;
  $("live-troubleshoot").hidden=true;$("live-control-tools").hidden=true;
  $("live-screen").classList.remove("interactive");
  $("live-image").onclick=null;
}
function showLiveTroubleshoot(run){
  livePausedForInput=true;
  const screen=$("live-screen");screen.classList.remove("analysis-mode","analysis-done","queue-mode");
  $("live-analysis").style.display="none";$("live-empty").style.display="none";
  if(liveHasFrame)$("live-image").style.display="block";
  $("live-troubleshoot").hidden=false;
  $("live-troubleshoot-title").textContent=run.stage||"Playwright needs your input";
  $("live-troubleshoot-detail").textContent=run.error||"The browser step stopped. Inspect the live page and troubleshoot it, then retry.";
  setLiveStatus("troubleshoot","Playwright paused · your input is needed");
}
async function sendLiveControl(action,extra={}){
  return api("/api/live/control","POST",{run_id:liveCurrentRunId,action,...extra});
}
function liveImagePoint(event){
  const image=$("live-image"),rect=image.getBoundingClientRect(),iw=image.naturalWidth,ih=image.naturalHeight;
  if(!iw||!ih||!rect.width||!rect.height)return null;
  const scale=Math.min(rect.width/iw,rect.height/ih),shownW=iw*scale,shownH=ih*scale;
  const left=rect.left+(rect.width-shownW)/2,top=rect.top+(rect.height-shownH)/2;
  const x=Math.floor((event.clientX-left)/scale),y=Math.floor((event.clientY-top)/scale);
  if(x<0||y<0||x>=iw||y>=ih)return null;
  return{x,y};
}
$("enable-live-controls").onclick=()=>{
  if(!livePausedForInput)return;
  liveControlsEnabled=true;$("live-control-tools").hidden=false;
  $("live-screen").classList.add("interactive");
  $("live-control-message").textContent="Controls enabled for this paused run only.";
};
$("live-image").addEventListener("click",async event=>{
  if(!livePausedForInput||!liveControlsEnabled)return;
  const point=liveImagePoint(event);if(!point)return;
  try{await sendLiveControl("click",point);$("live-control-message").textContent="Browser click sent."}
  catch(error){$("live-control-message").textContent=error.message}
});
$("send-live-text").onclick=async()=>{
  const field=$("live-control-text"),text=field.value;if(!text)return;
  try{await sendLiveControl("type",{text});field.value="";$("live-control-message").textContent="Text entered into the browser."}
  catch(error){$("live-control-message").textContent=error.message}
};
document.querySelectorAll("[data-live-key]").forEach(button=>button.onclick=async()=>{
  try{await sendLiveControl("press",{key:button.dataset.liveKey});$("live-control-message").textContent=button.dataset.liveKey+" sent."}
  catch(error){$("live-control-message").textContent=error.message}
});
$("retry-live-step").onclick=async()=>{try{await sendLiveControl("retry");hideLiveTroubleshoot();setLiveStatus("retrying","Retrying the interrupted Playwright step…")}catch(error){$("live-control-message").textContent=error.message}};
$("stop-live-step").onclick=async()=>{try{await sendLiveControl("stop");hideLiveTroubleshoot()}catch(error){$("live-control-message").textContent=error.message}};

function updateLivePhase(run){
  liveCurrentStage=run.stage||"";
  liveRunActive=run.status==="queued"||run.status==="running";
  const screen=$("live-screen");
  if(run.status==="running"&&/^Needs your input:/i.test(liveCurrentStage)){
    showLiveTroubleshoot(run);return;
  }
  if(livePausedForInput)hideLiveTroubleshoot();

  if(run.status==="queued"){
    showQueueAnimation(run.queue_position||null);
    return;
  }
  if(run.status==="running"&&screen.classList.contains("queue-mode")){
    screen.classList.remove("queue-mode");
    setLiveStatus("starting","Your turn · preparing Playwright");
  }
  if(screen.classList.contains("analysis-mode") && liveRunActive){
    renderAnalysisStage(liveCurrentStage);
    const analyzing=/^Analyzing/i.test(liveCurrentStage);
    setLiveStatus(
      analyzing?"paused-analysis":"paused",
      "Playwright paused \u00b7 "+(liveCurrentStage||"research in progress")
    );
  }

  if((run.status==="complete"||run.status==="error")&&screen.classList.contains("analysis-mode")){
    screen.classList.add("analysis-done");
    document.querySelector(".analysis-kicker").textContent=
      run.status==="complete"?"RESEARCH COMPLETE":"RESEARCH STOPPED";
    $("analysis-title").textContent=run.status==="complete"?"Analysis complete":"Run stopped";
    $("analysis-detail").textContent=run.status==="complete"
      ?"Your collected posts are ready to review."
      :"See the research status for details.";
    $("analysis-meter-fill").style.width=run.status==="complete"?"100%":"0%";
    $("analysis-meter-label").textContent=run.status==="complete"?"Complete":"Stopped";
    setLiveStatus("finished",run.status==="complete"?"Analysis complete":"Research run stopped");
  }
}
async function liveFrameHash(blob){
  const bytes=new Uint8Array(await blob.arrayBuffer());
  let hash=2166136261;
  for(let i=0;i<bytes.length;i++)hash=Math.imul(hash^bytes[i],16777619);
  return bytes.length+":"+hash;
}
function showLiveFrame(url,signature){
  const screen=$("live-screen"),image=$("live-image");
  const previous=image.dataset.frameUrl;
  screen.classList.remove("analysis-mode","analysis-done");
  $("live-analysis").style.display="none";
  $("live-empty").style.display="none";
  image.src=url;
  image.dataset.frameUrl=url;
  screen.style.setProperty("--live-frame-bg",'url("'+url+'")');
  screen.classList.add("has-frame");
  image.style.display="block";
  if(previous)setTimeout(()=>URL.revokeObjectURL(previous),1500);
  liveFrameSignature=signature;
  liveSameSince=Date.now();
  if(!livePausedForInput)if(!livePausedForInput)setLiveStatus("active","Playwright active \u00b7 browsing "+($("platform")?.value||"social media"));
}
function showPausedAnimation(){
  const screen=$("live-screen");
  if(screen.classList.contains("analysis-mode"))return;

  screen.classList.add("analysis-mode");
  $("live-image").style.display="none";
  $("live-empty").style.display="none";
  $("live-analysis").style.display="flex";

  renderAnalysisStage(liveCurrentStage);
  const analyzing=/^Analyzing/i.test(liveCurrentStage);
  setLiveStatus(
    analyzing?"paused-analysis":"paused",
    "Playwright paused \u00b7 "+(liveCurrentStage||"view unchanged for 8 seconds")
  );
}
function checkLiveStall(){
  if(!liveHasFrame||$("live-screen").classList.contains("analysis-mode"))return;
  const now=Date.now();
  const unchangedFor=now-liveSameSince;
  const noFramesFor=now-liveLastFrameAt;
  if(unchangedFor>=8000||noFramesFor>=8000)showPausedAnimation();
}
async function poll(id){
  $("download-csv").disabled=true;
  $("download-csv").onclick=null;
  msg("run-status","Starting\u2026");
  beginLiveRun(id);
  updateLivePhase({status:"queued",stage:"Waiting in queue",queue_position:1});
  const timer=setInterval(async()=>{
    try{
      let r=await api("/api/runs/"+id);
      refreshQueue();
      msg("run-status",r.status+" \u00b7 "+r.stage);
      updateLivePhase(r);
      if(r.status==="complete"){
        let o=await api("/api/runs/"+id+"/output");
        const records=o.records||[];
        heatmapRecords=records;if(!heatmapCsvA)$("heatmap-source-a").textContent="Current results · "+records.length+" posts";
        showRows(records);
        $("download-csv").disabled=records.length===0;
        $("download-csv").onclick=records.length?()=>window.location="/api/runs/"+id+"/export.csv":null;
      }
      if(r.status==="error"){ $("output").textContent=r.error||"Run failed.";msg("run-status","error · Run ended with an issue."); }if(r.status==="cancelled")msg("run-status","cancelled · Run ended. No results were saved.");
      if(r.status==="complete"||r.status==="error"||r.status==="cancelled")clearInterval(timer);
    }catch(e){
      clearInterval(timer);
      msg("run-status",e.message);
    }
  },2000);
}

function connectLive(){
  const scheme=location.protocol==="https:"?"wss":"ws";
  const socket=new WebSocket(scheme+"://"+location.host+"/ws/live?run_id="+encodeURIComponent(liveCurrentRunId));
  liveSocket=socket;
  socket.binaryType="blob";
  socket.onopen=()=>{
    if(!liveHasFrame&&$("live-screen").classList.contains("queue-mode"))setLiveStatus("queued","Waiting in queue");
    else if(!liveHasFrame)setLiveStatus("waiting","Waiting for Playwright activity\u2026");
  };
  socket.onmessage=async event=>{
    if(typeof event.data==="string"){
      if($("live-screen").classList.contains("analysis-mode"))return;
      if(!liveHasFrame){
        try{
          const state=JSON.parse(event.data);
          setLiveStatus("waiting",liveRunActive
            ?"Waiting for Playwright to open "+($("platform")?.value||"the selected site")+"\u2026"
            :(state.message||"Waiting for a research run"));
        }catch(e){}
      }
      return;
    }

    liveLastFrameAt=Date.now();
    if(liveFrameHashing)return;
    liveFrameHashing=true;
    try{
      const signature=await liveFrameHash(event.data);
      liveHasFrame=true;
      if(!liveSameSince)liveSameSince=Date.now();
      if(signature!==liveFrameSignature){
        const url=URL.createObjectURL(event.data);
        showLiveFrame(url,signature);
      }
    }catch(e){
      setLiveStatus("stream-error","Receiving the Playwright preview");
    }finally{
      liveFrameHashing=false;
    }
  };
  socket.onclose=()=>{
    if(liveSocket===socket){
      if(!liveHasFrame&&!$("live-screen").classList.contains("queue-mode"))setLiveStatus("waiting","Live preview disconnected \u00b7 reconnecting\u2026");
      setTimeout(connectLive,2000);
    }
  };
  socket.onerror=()=>{
    if(!liveHasFrame)setLiveStatus("waiting","Connecting to the Playwright preview\u2026");
  };
}
setInterval(checkLiveStall,500);
connectLive();
setInterval(refreshQueue,3000);
initSession();
$("admin-password").value=sessionStorage.getItem("geoffAdminPassword")||"";
$("unlock-settings").onclick=async()=>{sessionStorage.setItem("geoffAdminPassword",$("admin-password").value);try{await load();msg("model-message","Shared settings unlocked.",true)}catch(e){sessionStorage.removeItem("geoffAdminPassword");alert(e.message)}};
</script></main></body></html>"""


@app.websocket("/ws/live")
async def live_browser(websocket: WebSocket):
    await websocket.accept()
    token = websocket.cookies.get("geoff_session", "")
    owner_id = hashlib.sha256(token.encode()).hexdigest() if token else ""
    requested_run_id = websocket.query_params.get("run_id", "")
    try:
        while True:
            if (not owner_id or getattr(app.state, "current_owner", None) != owner_id
                    or getattr(app.state, "current_run_id", None) != requested_run_id):
                await websocket.send_json({"state":"idle","message":"Your Playwright view is paused while this run waits its turn."})
                await asyncio.sleep(0.8)
                continue
            page = getattr(app.state, "live_page", None)
            if page is None or page.is_closed():
                await websocket.send_json({
                    "state": "idle",
                    "message": "Waiting for GEOFF to open the Playwright browser.",
                })
                await asyncio.sleep(0.6)
                continue

            started = asyncio.get_running_loop().time()
            try:
                frame = await page.screenshot(
                    type="jpeg",
                    quality=55,
                    scale="css",
                )
                await websocket.send_bytes(frame)
            except Exception:
                await websocket.send_json({
                    "state": "idle",
                    "message": "Waiting for the browser page.",
                })
                await asyncio.sleep(0.4)
                continue

            elapsed = asyncio.get_running_loop().time() - started
            await asyncio.sleep(max(0, (1 / 15) - elapsed))
    except WebSocketDisconnect:
        pass
    except Exception:
        try:
            await websocket.close()
        except Exception:
            pass


@app.get("/", response_class=HTMLResponse)
async def home():
    return PAGE


@app.get("/api/session")
async def get_session(request: Request):
    token, owner_id, name = ensure_session(request, allow_pending=True)
    with closing(connect_db()) as conn:
        row = conn.execute("SELECT mode,account_id FROM sessions WHERE id=?", (owner_id,)).fetchone()
        username = None
        if row and row["account_id"]:
            account = conn.execute("SELECT username FROM accounts WHERE id=?", (row["account_id"],)).fetchone()
            username = account["username"] if account else None
    return session_response(request, token, {"display_name":name,"mode":row["mode"] if row else "pending","username":username})


@app.get("/api/profile/preferences")
async def get_profile_preferences(request: Request):
    _, owner_id, _ = ensure_session(request)
    with closing(connect_db()) as conn:
        session = conn.execute("SELECT mode,account_id,display_name FROM sessions WHERE id=?", (owner_id,)).fetchone()
    prefs = read_profile_preferences(session["mode"], session["account_id"], owner_id)
    return {"seed_limit": prefs.get("seed_limit", 3), "final_limit": prefs.get("final_limit", 10), "comment_limit": prefs.get("comment_limit", 8), "platform": prefs.get("platform", "bluesky"), "bsky_account_id": prefs.get("bsky_account_id", "default"), "reddit_account_id": prefs.get("reddit_account_id", "default"), "x_account_id": prefs.get("x_account_id", "default"), "queue_name": session["display_name"]}


@app.put("/api/profile/preferences")
async def save_profile_preferences(config: ProfilePreferences, request: Request):
    _, owner_id, _ = ensure_session(request)
    with closing(connect_db()) as conn:
        session = conn.execute("SELECT mode,account_id,display_name FROM sessions WHERE id=?", (owner_id,)).fetchone()
    values = config.model_dump()
    if session["mode"] != "user":
        values["bsky_account_id"] = "default"
        values["reddit_account_id"] = "default"
        values["x_account_id"] = "default"
    if values["queue_name"]:
        values["queue_name"] = " ".join(values["queue_name"].split()).strip()
        if not values["queue_name"] or any(ord(c) < 32 for c in values["queue_name"]):
            raise HTTPException(status_code=422, detail="Enter a valid queue name between 1 and 32 characters.")
    if session["mode"] == "user" and values["bsky_account_id"] != "default":
        with closing(connect_db()) as conn:
            found = conn.execute("SELECT 1 FROM user_bluesky_accounts WHERE id=? AND account_id=?", (values["bsky_account_id"], session["account_id"])).fetchone()
        if not found:
            raise HTTPException(status_code=422, detail="Choose a Bluesky account saved on your user account.")
    if values["platform"] == "reddit" and values["reddit_account_id"] != "default":
        with closing(connect_db()) as conn:
            found = conn.execute("SELECT 1 FROM user_reddit_accounts WHERE id=? AND account_id=?", (values["reddit_account_id"],session["account_id"])).fetchone()
        if not found:
            raise HTTPException(status_code=422, detail="Choose a Reddit account saved on your user account.")
    if values["platform"] == "x" and values["x_account_id"] != "default":
        with closing(connect_db()) as conn:
            found = conn.execute("SELECT 1 FROM user_x_accounts WHERE id=? AND account_id=?", (values["x_account_id"],session["account_id"])).fetchone()
        if not found:
            raise HTTPException(status_code=422, detail="Choose an X account saved on your user account.")
    if values["queue_name"]:
        with closing(connect_db()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            duplicate = conn.execute("SELECT 1 FROM sessions WHERE lower(display_name)=lower(?) AND id<>?", (values["queue_name"], owner_id)).fetchone()
            if duplicate:
                conn.rollback()
                raise HTTPException(status_code=409, detail="That queue name is already in use. Choose a different one.")
            conn.execute("UPDATE sessions SET display_name=? WHERE id=?", (values["queue_name"], owner_id))
            conn.commit()
    write_profile_preferences(session["mode"], session["account_id"], owner_id, values)
    return {"ok": True, "preferences": values}


@app.get("/api/bluesky/accounts")
async def list_user_bluesky_accounts(request: Request):
    _, owner_id, _ = ensure_session(request)
    with closing(connect_db()) as conn:
        session = conn.execute("SELECT mode,account_id FROM sessions WHERE id=?", (owner_id,)).fetchone()
        shared = read_settings()
        # Keep the shared default handle private in the public session UI. The
        # admin-only settings endpoint may still display it to the operator.
        items = [{"id":"default", "label":"Malik Collier — GEOFF default", "handle":"", "is_default":True}]
        if session["mode"] == "user":
            rows = conn.execute("SELECT id,label,handle FROM user_bluesky_accounts WHERE account_id=? ORDER BY created,id", (session["account_id"],)).fetchall()
            items.extend({"id":r["id"],"label":r["label"],"handle":r["handle"],"is_default":False} for r in rows)
    return {"accounts":items}


@app.post("/api/bluesky/accounts")
async def save_user_bluesky_account(config: UserBlueskyAccount, request: Request):
    _, owner_id, _ = ensure_session(request)
    with closing(connect_db()) as conn:
        session = conn.execute("SELECT mode,account_id FROM sessions WHERE id=?", (owner_id,)).fetchone()
    if session["mode"] != "user" or not session["account_id"]:
        raise HTTPException(status_code=403, detail="Sign in as a user to save personal Bluesky accounts. Guests can use the GEOFF default account.")
    label = " ".join(config.label.split()).strip()
    handle = config.handle.strip().lstrip("@").lower()
    if not re.fullmatch(r"[A-Za-z0-9._-]{3,200}", handle):
        raise HTTPException(status_code=422, detail="Enter a Bluesky handle such as name.bsky.social.")
    account_id = config.id or uuid.uuid4().hex
    with closing(connect_db()) as conn:
        existing = conn.execute("SELECT encrypted_password FROM user_bluesky_accounts WHERE id=? AND account_id=?", (account_id,session["account_id"])).fetchone()
        if not config.app_password and not existing:
            raise HTTPException(status_code=422, detail="Enter the Bluesky app password for this account.")
        encrypted = app.state.cipher.encrypt(config.app_password.encode()).decode() if config.app_password else existing["encrypted_password"]
        try:
            conn.execute("INSERT INTO user_bluesky_accounts(id,account_id,label,handle,encrypted_password) VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET label=excluded.label,handle=excluded.handle,encrypted_password=excluded.encrypted_password WHERE account_id=excluded.account_id", (account_id,session["account_id"],label,handle,encrypted))
            conn.commit()
        except sqlite3.IntegrityError:
            raise HTTPException(status_code=409, detail="That Bluesky handle is already saved on your account.")
    return {"ok":True,"id":account_id,"label":label,"handle":handle}


@app.delete("/api/bluesky/accounts/{account_id}")
async def delete_user_bluesky_account(account_id: str, request: Request):
    _, owner_id, _ = ensure_session(request)
    with closing(connect_db()) as conn:
        session = conn.execute("SELECT mode,account_id FROM sessions WHERE id=?", (owner_id,)).fetchone()
        if session["mode"] != "user":
            raise HTTPException(status_code=403, detail="Sign in as a user to manage saved Bluesky accounts.")
        conn.execute("DELETE FROM user_bluesky_accounts WHERE id=? AND account_id=?", (account_id,session["account_id"]))
        conn.commit()
    prefs = read_profile_preferences(session["mode"], session["account_id"], owner_id)
    if prefs.get("bsky_account_id") == account_id:
        prefs["bsky_account_id"] = "default"
        write_profile_preferences(session["mode"], session["account_id"], owner_id, prefs)
    return {"ok":True}


@app.post("/api/bluesky/accounts/{account_id}/test")
async def test_selected_bluesky_account(account_id: str, request: Request):
    _, owner_id, _ = ensure_session(request)
    manager = context = None
    try:
        manager, context, page = await open_bsky(owner_id, account_id)
        await page.goto("https://bsky.app/", wait_until="domcontentloaded", timeout=30000)
        return {"ok":True,"message":"Bluesky login is ready."}
    except Exception as exc:
        return {"ok":False,"message":f"Bluesky test failed: {type(exc).__name__}: {str(exc)[:1000]}"}
    finally:
        if context:
            try: await context.close()
            except Exception: pass
        if manager:
            try: await manager.__aexit__(None,None,None)
            except Exception: pass


@app.post("/api/auth/guest")
async def auth_guest(request: Request):
    token, owner_id, _ = ensure_session(request, allow_pending=True)
    with closing(connect_db()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        name = unique_session_name(conn, exclude_id=owner_id)
        conn.execute("UPDATE sessions SET mode='guest',account_id=NULL,display_name=? WHERE id=?", (name, owner_id))
        conn.commit()
    return session_response(request, token, {"display_name":name,"mode":"guest"})


@app.post("/api/auth/register")
async def auth_register(credentials: AuthCredentials, request: Request):
    username=credentials.username.strip()
    if not re.fullmatch(r"[A-Za-z0-9_.-]{3,32}", username):
        raise HTTPException(status_code=422, detail="Username must be 3–32 characters using letters, numbers, dots, dashes, or underscores.")
    if len(credentials.password) < 10:
        raise HTTPException(status_code=422, detail="Choose a password with at least 10 characters.")
    token, owner_id, _ = ensure_session(request, allow_pending=True)
    salt=secrets.token_bytes(16)
    digest=password_digest(credentials.password,salt)
    account_id=uuid.uuid4().hex
    with closing(connect_db()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        if conn.execute("SELECT 1 FROM accounts WHERE username=? COLLATE NOCASE", (username,)).fetchone():
            raise HTTPException(status_code=409, detail="That username is already registered. Sign in or choose another username.")
        conn.execute("INSERT INTO accounts(id,username,salt,password_hash) VALUES(?,?,?,?)", (account_id,username,salt.hex(),digest))
        display_name=unique_session_name(conn,username,owner_id)
        conn.execute("UPDATE sessions SET mode='user',account_id=?,display_name=? WHERE id=?", (account_id,display_name,owner_id))
        conn.commit()
    return session_response(request,token,{"display_name":display_name,"mode":"user","username":username})


@app.post("/api/auth/login")
async def auth_login(credentials: AuthCredentials, request: Request):
    username=credentials.username.strip()
    attempts=app.state.auth_failures
    key=username.casefold()
    now=asyncio.get_running_loop().time()
    recent=[t for t in attempts.get(key,[]) if now-t < 900]
    if len(recent)>=8:
        raise HTTPException(status_code=429, detail="Too many sign-in attempts. Wait 15 minutes and try again.")
    recent.append(now);attempts[key]=recent
    with closing(connect_db()) as conn:
        account=conn.execute("SELECT id,username,salt,password_hash FROM accounts WHERE username=? COLLATE NOCASE", (username,)).fetchone()
    valid=False
    if account:
        valid=hmac.compare_digest(password_digest(credentials.password,bytes.fromhex(account["salt"])),account["password_hash"])
    else:
        password_digest(credentials.password,b"GEOFF-login-dummy-salt")
    if not valid:
        raise HTTPException(status_code=401, detail="Username or password is incorrect.")
    attempts.pop(key,None)
    token, owner_id, _=ensure_session(request,allow_pending=True)
    saved = read_profile_preferences("user", account["id"], owner_id).get("queue_name")
    with closing(connect_db()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        display_name=unique_session_name(conn,saved or account["username"],owner_id)
        conn.execute("UPDATE sessions SET mode='user',account_id=?,display_name=? WHERE id=?", (account["id"],display_name,owner_id))
        conn.commit()
    return session_response(request,token,{"display_name":display_name,"mode":"user","username":account["username"]})


@app.post("/api/auth/switch")
async def auth_switch(request: Request):
    ensure_session(request)
    token,name=create_pending_session()
    return session_response(request,token,{"display_name":name,"mode":"pending"})


@app.put("/api/session")
async def rename_session(config: SessionName, request: Request):
    _, owner_id, _ = ensure_session(request)
    name = " ".join(config.display_name.split()).strip()
    if not name or any(ord(c) < 32 for c in name):
        raise HTTPException(status_code=422, detail="Enter a session name between 1 and 32 characters.")
    with closing(connect_db()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        duplicate = conn.execute(
            "SELECT 1 FROM sessions WHERE lower(display_name)=lower(?) AND id<>? LIMIT 1",
            (name, owner_id),
        ).fetchone()
        if duplicate:
            raise HTTPException(status_code=409, detail="That session name is already in use. Choose a different name.")
        conn.execute("UPDATE sessions SET display_name=? WHERE id=?", (name, owner_id))
        conn.commit()
        session = conn.execute("SELECT mode,account_id FROM sessions WHERE id=?", (owner_id,)).fetchone()
    prefs = read_profile_preferences(session["mode"], session["account_id"], owner_id)
    prefs["queue_name"] = name
    write_profile_preferences(session["mode"], session["account_id"], owner_id, prefs)
    return {"display_name": name}


@app.get("/api/queue")
async def get_queue(request: Request):
    _, owner_id, name = ensure_session(request)
    with closing(connect_db()) as conn:
        rows = conn.execute(
            "SELECT r.id,r.owner_id,r.status,s.display_name FROM runs r LEFT JOIN sessions s ON s.id=r.owner_id "
            "WHERE r.status IN ('queued','running') AND r.owner_id IS NOT NULL ORDER BY r.queue_order,r.rowid"
        ).fetchall()
    items=[]
    for row in rows:
        item={"display_name": row["display_name"] or "Research session", "status": row["status"]}
        if row["status"] == "queued":
            item["position"] = sum(1 for prior in rows[:len(items)] if prior["status"] in ("queued","running"))
        if row["owner_id"] == owner_id:
            item["own"] = True
            item["id"] = row["id"]
        items.append(item)
    return {"display_name": name, "items": items}


@app.get("/api/model")
async def get_model(request: Request):
    require_admin(request)
    s = read_settings()
    return {"base_url": s.get("base_url", ""), "model": s.get("model", ""), "has_key": bool(s.get("api_key"))}


@app.put("/api/model")
async def save_model(config: ModelSettings, request: Request):
    require_admin(request)
    base = config.base_url.strip().rstrip("/")
    if not base.startswith(("https://", "http://")):
        raise HTTPException(status_code=422, detail="Enter a complete HTTP or HTTPS API address.")
    write_setting("base_url", base)
    write_setting("model", config.model.strip())
    if config.api_key:
        write_setting("api_key", app.state.cipher.encrypt(config.api_key.encode()).decode())
    return {"ok": True}


@app.post("/api/model/test")
async def test_model(request: Request):
    require_admin(request)
    text = await ask_model([
        {"role": "system", "content": "Reply exactly: ARC connection ready."},
        {"role": "user", "content": "Confirm the connection."},
    ])
    return {"reply": text[:240]}


@app.get("/api/bluesky/account")
async def get_bluesky_account(request: Request):
    require_admin(request)
    s = read_settings()
    return {"handle": s.get("bsky_handle", ""), "has_password": bool(s.get("bsky_password"))}


@app.put("/api/bluesky/account")
async def save_bluesky_account(config: BlueskySettings, request: Request):
    require_admin(request)
    write_setting("bsky_handle", config.handle.strip())
    if config.app_password:
        write_setting("bsky_password", app.state.cipher.encrypt(config.app_password.encode()).decode())
    return {"ok": True}


@app.post("/api/bluesky/test")
async def test_bluesky(request: Request):
    require_admin(request)
    manager = context = None
    try:
        manager, context, page = await open_bsky()
        await page.goto("https://bsky.app/", wait_until="domcontentloaded", timeout=30000)
        return {"ok": True, "message": "Bluesky login is ready."}
    except Exception as exc:
        # Return HTTP 200 so the browser proxy does not replace the useful
        # diagnostic with its generic 502 HTML page.
        return {
            "ok": False,
            "message": f"Bluesky test failed: {type(exc).__name__}: {str(exc)[:1200]}",
        }
    finally:
        if context:
            try:
                await context.close()
            except Exception:
                pass
        if manager:
            try:
                await manager.__aexit__(None, None, None)
            except Exception:
                pass


@app.get("/api/reddit/default-account")
async def get_reddit_default_account(request: Request):
    require_admin(request)
    settings=read_settings()
    return {"username":settings.get("reddit_username", ""),"has_password":bool(settings.get("reddit_password"))}


@app.put("/api/reddit/default-account")
async def save_reddit_default_account(config: RedditAccountSettings, request: Request):
    require_admin(request)
    username=config.username.strip()
    if not username:
        raise HTTPException(status_code=422,detail="Enter the Reddit username for the shared default account.")
    write_setting("reddit_username",username)
    if config.password:
        write_setting("reddit_password",app.state.cipher.encrypt(config.password.encode()).decode())
    return {"ok":True}


@app.get("/api/reddit/accounts")
async def list_reddit_accounts(request: Request):
    _,owner_id,_=ensure_session(request)
    with closing(connect_db()) as conn:
        session=conn.execute("SELECT mode,account_id FROM sessions WHERE id=?",(owner_id,)).fetchone()
        settings=read_settings()
        accounts=[{"id":"default","label":"GEOFF default Reddit account","is_default":True}] if settings.get("reddit_username") and settings.get("reddit_password") else []
        if session["mode"]=="user":
            rows=conn.execute("SELECT id,label,username FROM user_reddit_accounts WHERE account_id=? ORDER BY created,id",(session["account_id"],)).fetchall()
            accounts.extend({"id":r["id"],"label":r["label"],"username":r["username"],"is_default":False} for r in rows)
    return {"accounts":accounts}


@app.post("/api/reddit/accounts")
async def save_user_reddit_account(config: UserRedditAccount, request: Request):
    _,owner_id,_=ensure_session(request)
    with closing(connect_db()) as conn:
        session=conn.execute("SELECT mode,account_id FROM sessions WHERE id=?",(owner_id,)).fetchone()
    if session["mode"]!="user" or not session["account_id"]:
        raise HTTPException(status_code=403,detail="Sign in as a GEOFF user to save a personal Reddit account.")
    username=config.username.strip()
    label=" ".join(config.label.split()).strip() or username
    account_id=config.id or uuid.uuid4().hex
    with closing(connect_db()) as conn:
        existing=conn.execute("SELECT encrypted_password FROM user_reddit_accounts WHERE id=? AND account_id=?",(account_id,session["account_id"])).fetchone()
        if not config.password and not existing:
            raise HTTPException(status_code=422,detail="Enter the Reddit password for this account.")
        encrypted=app.state.cipher.encrypt(config.password.encode()).decode() if config.password else existing["encrypted_password"]
        try:
            conn.execute("INSERT INTO user_reddit_accounts(id,account_id,label,username,encrypted_password) VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET label=excluded.label,username=excluded.username,encrypted_password=excluded.encrypted_password WHERE account_id=excluded.account_id",(account_id,session["account_id"],label,username,encrypted))
            conn.commit()
        except sqlite3.IntegrityError:
            raise HTTPException(status_code=409,detail="That Reddit username is already saved on your user account.")
    return {"ok":True,"id":account_id,"label":label,"username":username}


@app.delete("/api/reddit/accounts/{account_id}")
async def delete_user_reddit_account(account_id: str, request: Request):
    _,owner_id,_=ensure_session(request)
    with closing(connect_db()) as conn:
        session=conn.execute("SELECT mode,account_id FROM sessions WHERE id=?",(owner_id,)).fetchone()
        if session["mode"]!="user":
            raise HTTPException(status_code=403,detail="Sign in as a GEOFF user to manage personal Reddit accounts.")
        conn.execute("DELETE FROM user_reddit_accounts WHERE id=? AND account_id=?",(account_id,session["account_id"]))
        conn.commit()
    prefs=read_profile_preferences(session["mode"],session["account_id"],owner_id)
    if prefs.get("reddit_account_id")==account_id:
        prefs["reddit_account_id"]="default"
        write_profile_preferences(session["mode"],session["account_id"],owner_id,prefs)
    return {"ok":True}


@app.post("/api/reddit/accounts/{account_id}/test")
async def test_reddit_account(account_id: str, request: Request):
    _,owner_id,_=ensure_session(request)
    try:
        username,password=get_reddit_credentials(owner_id,account_id)
        from playwright.async_api import async_playwright
        from playwright_stealth import Stealth
        manager=await async_playwright().start()
        browser=None
        try:
            browser=await manager.chromium.launch(headless=False,args=["--no-sandbox"])
            context=await browser.new_context(viewport={"width":1280,"height":800})
            await Stealth().apply_stealth_async(context)
            page=await context.new_page()
            await login_reddit(page,username,password)
            await context.close()
        finally:
            if browser: await browser.close()
            await manager.stop()
        return {"ok":True,"message":"Reddit login succeeded."}
    except Exception as exc:
        return {"ok":False,"message":f"Reddit login failed: {type(exc).__name__}: {str(exc)[:900]}"}


@app.get("/api/x/default-account")
async def get_x_default_account(request: Request):
    require_admin(request)
    settings=read_settings()
    return {"username":settings.get("x_username", ""),"has_password":bool(settings.get("x_password"))}


@app.put("/api/x/default-account")
async def save_x_default_account(config: XAccountSettings, request: Request):
    require_admin(request)
    username=config.username.strip()
    if not username:
        raise HTTPException(status_code=422,detail="Enter the X username, email, or phone number for the shared default account.")
    settings=read_settings()
    if not config.password and not settings.get("x_password"):
        raise HTTPException(status_code=422,detail="Enter the X password for this account.")
    if not config.password and username.casefold()!=settings.get("x_username","").casefold():
        raise HTTPException(status_code=422,detail="Enter the password for the new X username before saving it.")
    write_setting("x_username",username)
    if config.password:write_setting("x_password",app.state.cipher.encrypt(config.password.encode()).decode())
    return {"ok":True}


@app.get("/api/x/accounts")
async def list_x_accounts(request: Request):
    _,owner_id,_=ensure_session(request)
    with closing(connect_db()) as conn:
        session=conn.execute("SELECT mode,account_id FROM sessions WHERE id=?",(owner_id,)).fetchone()
        settings=read_settings()
        accounts=[{"id":"default","label":"GEOFF default X account","is_default":True}] if settings.get("x_username") and settings.get("x_password") else []
        if session["mode"]=="user":
            rows=conn.execute("SELECT id,label,username FROM user_x_accounts WHERE account_id=? ORDER BY created,id",(session["account_id"],)).fetchall()
            accounts.extend({"id":r["id"],"label":r["label"],"username":r["username"],"is_default":False} for r in rows)
    return {"accounts":accounts}


@app.post("/api/x/accounts")
async def save_user_x_account(config: UserXAccount, request: Request):
    _,owner_id,_=ensure_session(request)
    with closing(connect_db()) as conn:
        session=conn.execute("SELECT mode,account_id FROM sessions WHERE id=?",(owner_id,)).fetchone()
    if session["mode"]!="user" or not session["account_id"]:
        raise HTTPException(status_code=403,detail="Sign in as a GEOFF user to save a personal X account.")
    username=config.username.strip()
    if not username:
        raise HTTPException(status_code=422,detail="Enter the X username, email, or phone number.")
    label=" ".join(config.label.split()).strip() or username
    account_id=config.id or uuid.uuid4().hex
    with closing(connect_db()) as conn:
        existing=conn.execute("SELECT username,encrypted_password FROM user_x_accounts WHERE id=? AND account_id=?",(account_id,session["account_id"])).fetchone()
        if not config.password and (not existing or username.casefold()!=existing["username"].casefold()):
            raise HTTPException(status_code=422,detail="Enter the X password for this account.")
        encrypted=app.state.cipher.encrypt(config.password.encode()).decode() if config.password else existing["encrypted_password"]
        try:
            conn.execute("INSERT INTO user_x_accounts(id,account_id,label,username,encrypted_password) VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET label=excluded.label,username=excluded.username,encrypted_password=excluded.encrypted_password WHERE account_id=excluded.account_id",(account_id,session["account_id"],label,username,encrypted))
            conn.commit()
        except sqlite3.IntegrityError:
            raise HTTPException(status_code=409,detail="That X username is already saved on your account.")
    return {"ok":True,"id":account_id,"label":label,"username":username}


@app.delete("/api/x/accounts/{account_id}")
async def delete_user_x_account(account_id: str, request: Request):
    _,owner_id,_=ensure_session(request)
    with closing(connect_db()) as conn:
        session=conn.execute("SELECT mode,account_id FROM sessions WHERE id=?",(owner_id,)).fetchone()
        if session["mode"]!="user":
            raise HTTPException(status_code=403,detail="Sign in as a GEOFF user to manage personal X accounts.")
        conn.execute("DELETE FROM user_x_accounts WHERE id=? AND account_id=?",(account_id,session["account_id"]))
        conn.commit()
    prefs=read_profile_preferences(session["mode"],session["account_id"],owner_id)
    if prefs.get("x_account_id")==account_id:
        prefs["x_account_id"]="default"
        write_profile_preferences(session["mode"],session["account_id"],owner_id,prefs)
    return {"ok":True}


@app.post("/api/x/accounts/{account_id}/test")
async def test_x_account(account_id: str, request: Request):
    _,owner_id,_=ensure_session(request)
    manager=context=None
    try:
        username,password=get_x_credentials(owner_id,account_id)
        from playwright.async_api import async_playwright
        from playwright_stealth import Stealth
        manager=await async_playwright().start()
        profile_key=hashlib.sha256((str(owner_id or "default")+":"+username.casefold()).encode()).hexdigest()[:20]
        chrome_installed = bool(shutil.which("google-chrome") or shutil.which("google-chrome-stable"))
        profile_root = "x-chrome-profiles" if chrome_installed else "x-profiles"
        profile_dir=DATA/profile_root/profile_key
        profile_dir.mkdir(mode=0o700,parents=True,exist_ok=True)
        context=await manager.chromium.launch_persistent_context(user_data_dir=str(profile_dir),headless=False,viewport={"width":1280,"height":800},args=["--no-sandbox"],channel="chrome" if chrome_installed else None)
        await Stealth().apply_stealth_async(context)
        page=context.pages[0] if context.pages else await context.new_page()
        await login_x(page,username,password)
        return {"ok":True,"message":"X login succeeded."}
    except Exception as exc:
        return {"ok":False,"message":f"X login failed: {type(exc).__name__}: {str(exc)[:1000]}"}
    finally:
        if context:
            try:await context.close()
            except Exception:pass
        if manager:
            try:await manager.stop()
            except Exception:pass

@app.post("/api/live/control")
async def control_live_browser(config: LiveControlRequest, request: Request):
    _, owner_id, _ = ensure_session(request)
    stoppage = getattr(app.state, "live_stoppage", None)
    if (not stoppage or stoppage.get("run_id") != config.run_id
            or stoppage.get("owner_id") != owner_id
            or getattr(app.state, "current_run_id", None) != config.run_id
            or getattr(app.state, "current_owner", None) != owner_id):
        raise HTTPException(status_code=409, detail="This run is not paused for user troubleshooting.")
    page = getattr(app.state, "live_page", None)
    if config.action in ("retry", "stop"):
        if stoppage.get("decision") is not None:
            raise HTTPException(status_code=409, detail="A response has already been submitted for this pause.")
        stoppage["decision"] = config.action
        stoppage["event"].set()
        return {"ok": True, "action": config.action}
    if not page or page.is_closed():
        raise HTTPException(status_code=409, detail="The Playwright page is no longer available.")
    if config.action == "click":
        viewport = page.viewport_size or {"width": 1280, "height": 900}
        if config.x >= viewport["width"] or config.y >= viewport["height"]:
            raise HTTPException(status_code=422, detail="The click is outside the browser preview.")
        await page.mouse.click(config.x, config.y)
    elif config.action == "type":
        if not config.text:
            raise HTTPException(status_code=422, detail="Enter text before sending it to the browser.")
        await page.keyboard.insert_text(config.text)
    elif config.action == "press":
        allowed = {"Enter", "Tab", "Escape", "Backspace", "Delete", "ArrowUp", "ArrowDown", "ArrowLeft", "ArrowRight", "Space"}
        if config.key not in allowed:
            raise HTTPException(status_code=422, detail="That key is not enabled for live troubleshooting.")
        await page.keyboard.press(config.key)
    else:
        raise HTTPException(status_code=422, detail="Use click, type, press, retry, or stop.")
    return {"ok": True}


@app.post("/api/runs")
async def start_run(request: RunRequest, http_request: Request):
    _, owner_id, display_name = ensure_session(http_request)
    if request.platform not in ("bluesky", "reddit", "x"):
        raise HTTPException(status_code=422, detail="Choose Bluesky, Reddit, or X.")
    _, model, _ = model_config()
    if "deepseek" not in model.lower():
        raise HTTPException(status_code=409, detail="Set model to DeepSeek-V4.1-Flash in Settings.")
    with closing(connect_db()) as conn:
        session = conn.execute("SELECT mode,account_id FROM sessions WHERE id=?", (owner_id,)).fetchone()
    prefs = read_profile_preferences(session["mode"], session["account_id"], owner_id)
    selected_bsky = prefs.get("bsky_account_id", "default") if request.platform == "bluesky" else "default"
    selected_reddit = prefs.get("reddit_account_id", "default") if request.platform == "reddit" else "default"
    selected_x = prefs.get("x_account_id", "default") if request.platform == "x" else "default"
    if request.platform == "bluesky":
        if not read_settings().get("bsky_handle") and (session["mode"] != "user" or selected_bsky == "default"):
            raise HTTPException(status_code=409, detail="The GEOFF default Bluesky account is not configured. Save the default account in Settings or add a personal account.")
        if selected_bsky != "default":
            get_bsky_credentials(owner_id, selected_bsky)
    elif request.platform == "reddit":
        try:
            get_reddit_credentials(owner_id, selected_reddit)
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
    else:
        try:
            get_x_credentials(owner_id, selected_x)
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
    seeds = list(dict.fromkeys(x.strip() for x in re.split(r"[\n,;]+", request.keywords) if x.strip()))[:10]
    run_id = uuid.uuid4().hex
    with closing(connect_db()) as conn:
        outstanding = conn.execute("SELECT COUNT(*) FROM runs WHERE owner_id=? AND status IN ('queued','running')", (owner_id,)).fetchone()[0]
        total = conn.execute("SELECT COUNT(*) FROM runs WHERE status IN ('queued','running')").fetchone()[0]
        if outstanding >= 3:
            raise HTTPException(status_code=429, detail="Your session already has three active runs. Wait for one to finish before adding another.")
        if total >= 50:
            raise HTTPException(status_code=503, detail="The shared research queue is full. Please try again later.")
        order = conn.execute("SELECT COALESCE(MAX(queue_order),0)+1 FROM runs").fetchone()[0]
        conn.execute(
            "INSERT INTO runs(id,status,stage,keywords,expanded,results,owner_id,platform,seed_limit,final_limit,queue_order,bsky_account_id,reddit_account_id,x_account_id,comment_limit) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (run_id, "queued", "Waiting in queue", json.dumps(seeds), "[]", "[]", owner_id, request.platform, request.seed_limit, request.final_limit, order, selected_bsky, selected_reddit, selected_x, request.comment_limit),
        )
        conn.commit()
    app.state.queue_wakeup.set()
    return {"id": run_id}


@app.post("/api/runs/{run_id}/cancel")
async def cancel_run(run_id: str, request: Request):
    _,owner_id,_=ensure_session(request)
    with closing(connect_db()) as conn:
        row=conn.execute("SELECT status FROM runs WHERE id=? AND owner_id=?",(run_id,owner_id)).fetchone()
        if not row:
            raise HTTPException(status_code=404,detail="Run not found.")
        if row["status"] not in ("queued","running"):
            raise HTTPException(status_code=409,detail="This run has already ended.")
        if row["status"]=="queued":
            conn.execute("UPDATE runs SET status='cancelled',stage='Cancelled',error=NULL,results='[]',updated=CURRENT_TIMESTAMP WHERE id=?",(run_id,))
            conn.commit()
            app.state.queue_wakeup.set()
            return {"ok":True,"status":"cancelled"}
    task=getattr(app.state,"current_pipeline_task",None)
    if getattr(app.state,"current_run_id",None)!=run_id or not task:
        raise HTTPException(status_code=409,detail="The running job is changing state. Refresh the queue and try again.")
    task.cancel()
    app.state.queue_wakeup.set()
    return {"ok":True,"status":"cancelling"}


@app.post("/api/heatmap/coordinates")
async def heatmap_coordinates(config: HeatmapRequest, request: Request):
    _, owner_id, _ = ensure_session(request)
    run = require_owned_run(config.run_id, owner_id) if config.run_id else None
    locations=list(dict.fromkeys(x.strip()[:160] for x in config.locations if x.strip()))[:100]
    if not locations:
        raise HTTPException(status_code=422,detail="Provide at least one geography value.")
    try:
        points = await resolve_map_coordinates(locations)
        if run is not None and points:
            estimates = {place_key(point["location"]): point for point in points}
            for post in run.get("results", []):
                place = place_key(post.get("geography"))
                point = estimates.get(place)
                if point and not has_map_coordinates(post):
                    apply_map_point(post, point)
                    post["coordinate_status"] = "Approximate public place center"
            update_run(config.run_id, results=json.dumps(run.get("results", []), ensure_ascii=False))
        return {"points":points}
    except Exception as exc:
        raise HTTPException(status_code=502,detail=f"Could not estimate map locations: {str(exc)[:300]}") from exc


@app.get("/api/runs/{run_id}/output")
async def get_run_output(run_id: str, request: Request):
    _, owner_id, _ = ensure_session(request)
    run = require_owned_run(run_id, owner_id)
    return {"records": output_records(run)}


@app.get("/api/runs/{run_id}/export.csv")
async def export_run_csv(run_id: str, request: Request):
    import csv
    import io
    _, owner_id, _ = ensure_session(request)
    run = require_owned_run(run_id, owner_id)
    records = output_records(run)
    if not records:
        raise HTTPException(status_code=409, detail="This run has no collected posts to export.")
    fields = [
        "item_id", "platform", "author", "published_at", "url", "language",
        "original_text", "translated_text", "translation_provider", "translation_model",
        "queries", "geography", "latitude", "longitude", "coordinate_scale", "coordinate_radius_km",
        "coordinate_confidence", "coordinate_source", "coordinate_status", "run_id", "is_new",
    ]
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=fields, extrasaction="ignore")
    writer.writeheader()
    for record in records:
        writer.writerow(record["row"])
    filename = f"geoff-{run_id}.csv"
    return Response(content=buffer.getvalue(), media_type="text/csv; charset=utf-8", headers={"Content-Disposition": f'attachment; filename="{filename}"'})


@app.get("/api/runs/{run_id}")
async def get_run(run_id: str, request: Request):
    _, owner_id, _ = ensure_session(request)
    run = require_owned_run(run_id, owner_id)
    if run.get("status") == "queued":
        with closing(connect_db()) as conn:
            run["queue_position"] = conn.execute(
                "SELECT COUNT(*) FROM runs WHERE status='queued' AND owner_id IS NOT NULL AND queue_order<=?",
                (run.get("queue_order"),),
            ).fetchone()[0]
    return run

