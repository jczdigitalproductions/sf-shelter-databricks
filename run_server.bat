@echo off
REM Starts the SF Shelter & Outreach Mapper backend (serves the page at http://localhost:8000/)
REM Must run from backend\ so config.py loads backend\.env and the local modules import correctly.

cd /d "%~dp0backend"

if not exist ".venv\Scripts\python.exe" (
  echo [ERROR] Virtual environment not found at backend\.venv
  echo Create it with:  python -m venv .venv  then install the packages.
  pause
  exit /b 1
)

echo Starting server on http://localhost:8000/  (Ctrl+C to stop)
echo For your phone: run "ngrok http 8000" in another window and open the https URL.
echo.

REM "run_server.bat reload" auto-restarts when a .py file changes (.env changes still need a manual restart)
set RELOAD=
if /i "%~1"=="reload" set RELOAD=--reload

".venv\Scripts\python.exe" -m uvicorn main:app --host 0.0.0.0 --port 8000 %RELOAD%

pause
