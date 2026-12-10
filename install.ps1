$ErrorActionPreference = 'Stop'
$ProjectDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ProjectDir

$PythonCommand = Get-Command python -ErrorAction SilentlyContinue
if (-not $PythonCommand) {
    $PythonCommand = Get-Command py -ErrorAction SilentlyContinue
}
if (-not $PythonCommand) {
    throw 'Python 3.10 or newer is required. Install Python from python.org and rerun this script.'
}

if ($PythonCommand.Name -eq 'py.exe' -or $PythonCommand.Name -eq 'py') {
    & $PythonCommand.Source -3 -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 10) else "Python 3.10 or newer is required.")'
} else {
    & $PythonCommand.Source -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 10) else "Python 3.10 or newer is required.")'
}
if ($LASTEXITCODE -ne 0) { throw 'Python 3.10 or newer is required.' }

if (-not (Test-Path '.venv')) {
    if ($PythonCommand.Name -eq 'py.exe' -or $PythonCommand.Name -eq 'py') {
        & $PythonCommand.Source -3 -m venv .venv
    } else {
        & $PythonCommand.Source -m venv .venv
    }
    if ($LASTEXITCODE -ne 0) { throw 'Could not create the Python virtual environment.' }
}

& .venv\Scripts\python.exe -m pip install --upgrade pip
if ($LASTEXITCODE -ne 0) { throw 'Could not update pip.' }
& .venv\Scripts\python.exe -m pip install -r requirements.txt
if ($LASTEXITCODE -ne 0) { throw 'Could not install GEOFF Python dependencies.' }
& .venv\Scripts\python.exe -m playwright install chromium firefox
if ($LASTEXITCODE -ne 0) { throw 'Could not install Playwright browser binaries.' }

Write-Host ''
Write-Host 'GEOFF dependencies and browser binaries are installed.'
Write-Host 'Set GEOFF_ADMIN_PASSWORD, then start the server with:'
Write-Host '  .venv\Scripts\python.exe -m uvicorn app:app --host 127.0.0.1 --port 8000'
Write-Host 'Open http://127.0.0.1:8000 in your browser.'
