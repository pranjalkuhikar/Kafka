@echo off
chcp 65001 >nul
title Start Consumer Server
cls

echo.
echo ╔══════════════════════════════════════════════════════════════════╗
echo ║    🟩 CONSUMER SERVER - Starting up...                          ║
echo ╚══════════════════════════════════════════════════════════════════╝
echo.

cd /d "%~dp0"

if not exist "node_modules" (
    echo 📦 Installing dependencies first...
    call npm install --no-audit --no-fund
    echo.
)

echo 🚀 Launching Consumer Server on port %CONSUMER_PORT% (or 3002 default)...
echo.
call npm run consumer

echo.
echo Server stopped.
pause
