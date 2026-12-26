@echo off
setlocal
title Real-Time Ad Delivery Platform - Demo Launcher

set "DISTRO=Ubuntu-24.04"
set "WIN_PATH=%~dp0"
if "%WIN_PATH:~-1%"=="\" set "WIN_PATH=%WIN_PATH:~0,-1%"

echo ========================================================
echo   Starting Real-Time Ad Delivery Platform (WSL2 Docker)
echo ========================================================
echo.

for /f "usebackq delims=" %%i in (`wsl -d %DISTRO% -u root -- wslpath -u "%WIN_PATH%"`) do set "WSL_PATH=%%i"
if not defined WSL_PATH (
    echo [ERROR] Could not resolve project path inside WSL2 distro "%DISTRO%".
    pause
    exit /b 1
)

echo [1/3] Starting Docker Compose stack from %WSL_PATH% ...
wsl -d %DISTRO% -u root -- docker compose -f "%WSL_PATH%/docker-compose.yml" up -d
if errorlevel 1 (
    echo [ERROR] docker compose failed to start. Make sure Docker Engine is installed in WSL2 "%DISTRO%".
    pause
    exit /b 1
)

echo [2/3] Waiting for Ad Server at http://localhost:8080/actuator/health ...
powershell -NoProfile -Command "$ready=$false; for($i=0;$i -lt 45;$i++){ try { $r=Invoke-RestMethod http://localhost:8080/actuator/health -TimeoutSec 2; if($r.status -eq 'UP'){ $ready=$true; break } } catch {}; Start-Sleep -Seconds 2 }; if($ready){ exit 0 } else { exit 1 }"
if errorlevel 1 (
    echo [WARN] Timed out waiting for health check, opening browser anyway...
) else (
    echo       Ad Server is UP!
)

echo [3/3] Opening dashboard in your browser...
start "" http://localhost:8080/

echo.
echo ========================================================
echo   LIVE: Dashboard  http://localhost:8080/
echo         Flink UI   http://localhost:8081/
echo.
echo   KEEP THIS WINDOW OPEN while using the project.
echo   Press Ctrl+C or close this window to stop WSL keepalive.
echo   To stop containers: wsl -d %DISTRO% -u root -- docker compose -f "%WSL_PATH%/docker-compose.yml" down
echo ========================================================
echo.
wsl -d %DISTRO% -u root -- sleep infinity
