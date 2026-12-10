#!/usr/bin/env sh
set -eu

PROJECT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
cd "$PROJECT_DIR"

if command -v python3 >/dev/null 2>&1; then
    PYTHON=python3
elif command -v python >/dev/null 2>&1; then
    PYTHON=python
else
    echo "Python 3.10 or newer is required. Install Python and rerun this script." >&2
    exit 1
fi

"$PYTHON" - <<'PY'
import sys
if sys.version_info < (3, 10):
    raise SystemExit("Python 3.10 or newer is required.")
print(f"Using Python {sys.version.split()[0]}")
PY

if [ ! -d .venv ]; then
    "$PYTHON" -m venv .venv
fi

.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -r requirements.txt

case "$(uname -s)" in
    Linux)
        if [ "${GEOFF_SKIP_SYSTEM_DEPS:-0}" != "1" ]; then
            if command -v apt-get >/dev/null 2>&1 && command -v sudo >/dev/null 2>&1; then
                sudo .venv/bin/python -m playwright install-deps chromium firefox
            elif command -v apt-get >/dev/null 2>&1 && [ "$(id -u)" -eq 0 ]; then
                .venv/bin/python -m playwright install-deps chromium firefox
            else
                echo "Could not install Linux browser libraries automatically."
                echo "Install system packages with: sudo .venv/bin/python -m playwright install-deps chromium firefox"
                echo "Then rerun this script with GEOFF_SKIP_SYSTEM_DEPS=1."
                exit 1
            fi
        fi
        ;;
esac

.venv/bin/python -m playwright install chromium firefox

echo
echo "GEOFF dependencies and browser binaries are installed."
echo "Set GEOFF_ADMIN_PASSWORD, then start the server with:"
echo "  .venv/bin/python -m uvicorn app:app --host 127.0.0.1 --port 8000"
echo "Open http://127.0.0.1:8000 in your browser."
