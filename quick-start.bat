@echo off
chcp 65001 >nul
title Kafka Message Queue - Quick Start
cls

echo.
echo ╔══════════════════════════════════════════════════════════════════╗
echo ║    🚀 KAFKA MESSAGE QUEUE - QUICK START WIZARD                   ║
echo ╚══════════════════════════════════════════════════════════════════╝
echo.
echo This script will help you get started step-by-step.
echo.

:: ── Check prerequisites ──────────────────────────────────────────
echo ──────────────────────────────────────────────────────────────────
echo [1/5] Checking prerequisites...
echo.

where node >nul 2>nul
if errorlevel 1 (
    echo ❌ Node.js is NOT installed!
    echo    Please download it from: https://nodejs.org/ (LTS version)
    echo.
    pause
    exit /b 1
)
echo ✅ Node.js:
node --version

where npm >nul 2>nul
if errorlevel 1 (
    echo ❌ npm is not available
    pause
    exit /b 1
)
echo ✅ npm:
npm --version

where docker >nul 2>nul
if errorlevel 1 (
    echo ⚠️  Docker NOT found! Kafka will NOT work without it.
    echo    Install from: https://www.docker.com/products/docker-desktop/
    echo    And MAKE SURE Docker Desktop is RUNNING (look for 🐳 in tray)
    echo.
    set /p CONTINUE=Continue anyway? (Y/N):
    if /i not "%CONTINUE%"=="Y" (
        pause
        exit /b 1
    )
) else (
    echo ✅ Docker:
    docker --version
)
echo.

:: ── Check node_modules ────────────────────────────────────────────
echo ──────────────────────────────────────────────────────────────────
echo [2/5] Checking dependencies (node_modules)...
echo.

if not exist "node_modules" (
    echo 📦 node_modules not found. Running 'npm install' now...
    call npm install --no-audit --no-fund
    if errorlevel 1 (
        echo ❌ npm install failed.
        pause
        exit /b 1
    )
)
echo ✅ Dependencies are installed!
echo.

:: ── Start Kafka ──────────────────────────────────────────────────
echo ──────────────────────────────────────────────────────────────────
echo [3/5] Starting Kafka stack via Docker Compose...
echo.

where docker >nul 2>nul
if not errorlevel 1 (
    echo 🐳 Starting Zookeeper, Kafka Broker, and Kafka UI...
    call docker-compose up -d
    echo.
    echo ⏳ Waiting 30 seconds for Kafka to initialize...
    echo    (You can watch progress in Docker Desktop or: docker-compose logs -f)
    timeout /t 30 /nobreak >nul
    echo.
    echo 📋 Current containers running:
    call docker-compose ps
    echo.
    echo 🌐 Kafka UI: http://localhost:8080
) else (
    echo ⚠️  Skipping Docker start.
    echo    Make sure you have Kafka running on localhost:9092 manually!
    echo.
)

:: ── Show instructions ────────────────────────────────────────────
echo ──────────────────────────────────────────────────────────────────
echo [4/5] Starting the servers...
echo.
echo 🟥 You need to OPEN 2 NEW PowerShell/Terminal windows:
echo.
echo    🟥 WINDOW 1 - PRODUCER SERVER (runs on port 3001):
echo       cd /d "%~dp0"
echo       npm run producer
echo.
echo    🟩 WINDOW 2 - CONSUMER SERVER (runs on port 3002):
echo       cd /d "%~dp0"
echo       npm run consumer
echo.

:: ── Ask if user wants to run the demo ────────────────────────────
echo ──────────────────────────────────────────────────────────────────
echo [5/5] Ready to test!
echo.
echo 💡 QUICK LINKS:
echo    Producer API: http://localhost:3001
echo    Consumer messages: http://localhost:3002/messages?format=pretty
echo    Consumer stats: http://localhost:3002/stats
echo    Kafka UI Dashboard: http://localhost:8080
echo    Read the beginner guide: docs\BEGINNER_WALKTHROUGH.md
echo.

set /p RUNDEMO=Run automated demo test suite now? (requires servers running first) (Y/N):
if /i "%RUNDEMO%"=="Y" (
    echo.
    echo 🚀 Launching demo test suite...
    call node scripts\test-demo.js
)

echo.
echo ╔══════════════════════════════════════════════════════════════════╗
echo ║    ✅ SETUP COMPLETE! NOW GO BUILD SOMETHING AMAZING.          ║
echo ╚══════════════════════════════════════════════════════════════════╝
echo.
pause
