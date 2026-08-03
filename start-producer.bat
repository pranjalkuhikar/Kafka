@echo off
chcp 65001 >nul
title Start Producer Server
cls

echo.
echo ╔══════════════════════════════════════════════════════════════════╗
echo ║    🟥 PRODUCER SERVER - Starting up...                          ║
echo ╚══════════════════════════════════════════════════════════════════╝
echo.

cd /d "%~dp0"

if not exist "node_modules" (
    echo 📦 Installing dependencies first...
    call npm install --no-audit --no-fund
    echo.
)

echo 🚀 Launching Producer Server on port %PRODUCER_PORT% (or 3001 default)...
echo.
call npm run producer

echo.
echo Server stopped.
pause
