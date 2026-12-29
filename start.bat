@echo off
cd /d "%~dp0"
echo [m2c] Checking Python...
python --version >nul 2>&1
if errorlevel 1 (
  echo [m2c] Python not found. Install Python 3.9+ from python.org, check "Add to PATH".
  pause
  exit /b 1
)
echo [m2c] Checking dependencies: fastapi / uvicorn / qrcode...
python -m pip install -q -r requirements.txt
if errorlevel 1 (
  echo [m2c] Dependency install failed. Check network and retry.
  pause
  exit /b 1
)
echo [m2c] Starting... Close this window to stop the service.
python server.py
pause
