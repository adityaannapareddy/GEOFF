"""Open X in GEOFF's own persistent Playwright profile for manual login/troubleshooting.
Run with GEOFF stopped so Chromium does not lock the same profile directory.
"""
import asyncio
import hashlib
import shutil
from contextlib import closing
from cryptography.fernet import Fernet
from playwright.async_api import async_playwright
from playwright_stealth import Stealth
import app


def choose_session():
    app.app.state.cipher = Fernet(app.KEY.read_bytes())
    with closing(app.connect_db()) as conn:
        sessions = conn.execute(
            "SELECT id, display_name, mode, account_id FROM sessions "
            "WHERE mode IN ('guest','user') ORDER BY created DESC"
        ).fetchall()
    if not sessions:
        raise SystemExit("No guest or user session exists yet. Sign in to GEOFF first.")
    print("Choose the GEOFF session whose X profile you want to open:")
    for i, row in enumerate(sessions, 1):
        print(f"{i}. {row['display_name']} ({row['mode']})")
    while True:
        try:
            index = int(input("Session number: ").strip()) - 1
            if 0 <= index < len(sessions):
                return sessions[index]
        except ValueError:
            pass
        print("Enter one of the listed numbers.")


async def main():
    session = choose_session()
    owner_id = session["id"]
    prefs = app.read_profile_preferences(session["mode"], session["account_id"], owner_id)
    account_id = prefs.get("x_account_id", "default")
    try:
        username, _password = app.get_x_credentials(owner_id, account_id)
    except RuntimeError as exc:
        if "Save or select an X account" not in str(exc):
            raise
        print("This GEOFF session has no saved X account yet.")
        username = input("Enter the X username you plan to configure in GEOFF: ").strip()
        if not username:
            raise SystemExit("An X username is needed to choose the matching persistent browser profile.")
    profile_key = hashlib.sha256(
        (str(owner_id) + ":" + username.casefold()).encode()
    ).hexdigest()[:20]
    chrome_installed = bool(shutil.which("google-chrome") or shutil.which("google-chrome-stable"))
    profile_root = "x-chrome-profiles" if chrome_installed else "x-profiles"
    profile_dir = app.DATA / profile_root / profile_key
    profile_dir.mkdir(mode=0o700, parents=True, exist_ok=True)

    async with async_playwright() as playwright:
        context = await playwright.chromium.launch_persistent_context(
            user_data_dir=str(profile_dir),
            headless=False,
            viewport={"width": 1280, "height": 800},
            args=["--no-sandbox"],
            channel="chrome" if chrome_installed else None,
        )
        try:
            await Stealth().apply_stealth_async(context)
            page = context.pages[0] if context.pages else await context.new_page()
            await page.goto("https://x.com/home", wait_until="domcontentloaded", timeout=45000)
            print("X is open with the persistent profile for this GEOFF session and username.")
            print("Later, configure the same X username in GEOFF to reuse this browser session.")
            print("Sign in or troubleshoot manually. Close the browser, then restart GEOFF.")
            await asyncio.to_thread(input, "Press Enter here to close the browser when finished... ")
        finally:
            await context.close()


if __name__ == "__main__":
    asyncio.run(main())
