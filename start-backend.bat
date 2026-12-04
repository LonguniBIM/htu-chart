@echo off
setlocal

set "BACKEND_DIR=D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\backend"
set "PYTHON_EXE=%BACKEND_DIR%\.venv\Scripts\python.exe"

if not exist "%PYTHON_EXE%" (
    exit /b 1
)

powershell.exe -NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -Command "Start-Process -FilePath '%PYTHON_EXE%' -ArgumentList '-m','uvicorn','app.main:app','--host','127.0.0.1','--port','8001','--workers','1' -WorkingDirectory '%BACKEND_DIR%' -WindowStyle Hidden"
exit /b %ERRORLEVEL%
