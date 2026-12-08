@echo off
setlocal

set "BACKEND_DIR=%~dp0backend"
if not exist "%BACKEND_DIR%\.venv\Scripts\python.exe" (
    set "BACKEND_DIR=D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\backend"
)
set "PYTHON_EXE=%BACKEND_DIR%\.venv\Scripts\python.exe"
set "PORT=8001"
set "LOG_DIR=%TEMP%\topstep-chart-backend"
set "LOG_FILE=%LOG_DIR%\stderr.log"

if not exist "%LOG_DIR%" mkdir "%LOG_DIR%"

if not exist "%PYTHON_EXE%" (
    >> "%LOG_FILE%" echo [%DATE% %TIME%] ERROR: Python executable not found: %PYTHON_EXE%
    exit /b 1
)

powershell.exe -NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -Command "$port = %PORT%; $logFile = '%LOG_FILE%'; $pids = @(Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue | Select-Object -ExpandProperty OwningProcess -Unique); foreach ($pidToKill in $pids) { if ($pidToKill -and $pidToKill -gt 0) { Stop-Process -Id $pidToKill -Force -ErrorAction SilentlyContinue; Wait-Process -Id $pidToKill -Timeout 5 -ErrorAction SilentlyContinue } }; for ($i = 0; $i -lt 25; $i++) { if (-not (Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue)) { break }; Start-Sleep -Milliseconds 200 }; $proc = Start-Process -FilePath '%PYTHON_EXE%' -ArgumentList '-m','uvicorn','app.main:app','--host','127.0.0.1','--port','%PORT%','--workers','1' -WorkingDirectory '%BACKEND_DIR%' -RedirectStandardError $logFile -WindowStyle Hidden -PassThru; for ($i = 0; $i -lt 25; $i++) { Start-Sleep -Milliseconds 200; if ($proc.HasExited) { if ($proc.ExitCode -ne 0) { exit $proc.ExitCode } else { exit 1 } }; if (Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue) { exit 0 } }; exit 0"
exit /b %ERRORLEVEL%
