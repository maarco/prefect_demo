@echo off
REM Prefect + Informatica Cloud Demo Installation Script
REM Windows Batch Script for complete environment setup

echo =====================================================
echo PREFECT + INFORMATICA CLOUD DEMO INSTALLATION
echo =====================================================
echo.

REM Check if Python is installed
python --version >nul 2>&1
if %errorlevel% neq 0 (
    echo ❌ Python is not installed or not in PATH
    echo Please install Python 3.9+ from https://python.org
    pause
    exit /b 1
)

REM Get Python version
for /f "tokens=2" %%i in ('python --version 2^>^&1') do set PYTHON_VERSION=%%i
echo ✅ Found Python %PYTHON_VERSION%

REM Create virtual environment if it doesn't exist
if not exist "prefect_env" (
    echo 📦 Creating virtual environment...
    python -m venv prefect_env
    if %errorlevel% neq 0 (
        echo ❌ Failed to create virtual environment
        pause
        exit /b 1
    )
    echo ✅ Virtual environment created successfully
) else (
    echo ✅ Virtual environment already exists
)

REM Activate virtual environment
echo 🔄 Activating virtual environment...
call prefect_env\Scripts\activate.bat
if %errorlevel% neq 0 (
    echo ❌ Failed to activate virtual environment
    pause
    exit /b 1
)

REM Upgrade pip
echo 📦 Upgrading pip...
python -m pip install --upgrade pip
if %errorlevel% neq 0 (
    echo ⚠️  Warning: Failed to upgrade pip, continuing...
)

REM Install required packages
echo 📦 Installing required packages...
pip install -r requirements.txt
if %errorlevel% neq 0 (
    echo ❌ Failed to install required packages
    echo Please check requirements.txt and your internet connection
    pause
    exit /b 1
)

echo ✅ Package installation completed successfully

REM Set up environment variables
echo 🔧 Setting up environment configuration...
if not exist ".env" (
    copy ".env.example" ".env"
    echo ✅ Environment configuration file created from template
    echo ⚠️  IMPORTANT: Please edit .env file with your actual credentials
    echo    - Set IICS_USERNAME and IICS_PASSWORD for Informatica Cloud
    echo    - Set database connection strings if using lineage tracking
) else (
    echo ✅ Environment configuration file already exists
)

REM Initialize Prefect
echo 🚀 Initializing Prefect...
prefect version
if %errorlevel% neq 0 (
    echo ❌ Prefect installation verification failed
    pause
    exit /b 1
)

REM Create default work pool
echo 🏊 Creating default work pool...
prefect work-pool create --type process default-process-pool 2>nul
if %errorlevel% equ 0 (
    echo ✅ Default work pool created
) else (
    echo ✅ Default work pool already exists
)

REM Run health check
echo 🔍 Running system health check...
python utils/health_check.py
set HEALTH_CHECK_RESULT=%errorlevel%

echo.
echo =====================================================
echo INSTALLATION SUMMARY
echo =====================================================

if %HEALTH_CHECK_RESULT% equ 0 (
    echo ✅ STATUS: READY FOR PRODUCTION
    echo All systems are operational
) else if %HEALTH_CHECK_RESULT% equ 2 (
    echo ⚠️  STATUS: PARTIAL SETUP
    echo Core systems ready, some features may be limited
) else (
    echo ❌ STATUS: REQUIRES ATTENTION
    echo Critical issues detected - please review health check output
)

echo.
echo 📋 NEXT STEPS:
echo 1. Edit .env file with your Informatica Cloud credentials
echo 2. Run: scripts\setup_connections.bat to configure connections
echo 3. Run: scripts\start_prefect_server.bat to start Prefect server
echo 4. Run: scripts\deploy_flows.bat to deploy demonstration flows
echo.
echo 📚 For detailed instructions, see docs\README.md
echo.

pause