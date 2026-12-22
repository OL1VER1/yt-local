@echo off
cd /d "%~dp0"
start "" "http://127.0.0.1:8000/"
timeout /t 2 /nobreak >nul
python -m uvicorn app:app --host 127.0.0.1 --port 8000
pause
