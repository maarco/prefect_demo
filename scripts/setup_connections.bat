@echo off
REM Prefect Connection Setup Script
REM Configure Informatica Cloud and database connections

echo =====================================================
echo PREFECT CONNECTION SETUP
echo =====================================================
echo.

REM Check if virtual environment exists
if not exist "prefect_env\Scripts\activate.bat" (
    echo ❌ Virtual environment not found
    echo Please run install.bat first
    pause
    exit /b 1
)

REM Activate virtual environment
echo 🔄 Activating virtual environment...
call prefect_env\Scripts\activate.bat

REM Load environment variables if .env exists
if exist ".env" (
    echo 📄 Loading environment variables from .env file...
    REM Note: This is a basic approach. For production, consider more robust env loading
    for /f "usebackq tokens=1,2 delims==" %%i in (".env") do (
        if not "%%i"=="" (
            if not "%%i:~0,1%"=="#" (
                set "%%i=%%j"
            )
        )
    )
)

echo 🔧 Starting connection setup process...
echo.

REM Check if we should use interactive mode
set /p INTERACTIVE_MODE=Use interactive setup mode? (Y/n): 
if /i "%INTERACTIVE_MODE%"=="n" (
    set USE_INTERACTIVE=false
) else (
    set USE_INTERACTIVE=true
)

if "%USE_INTERACTIVE%"=="true" (
    echo 💬 Running interactive connection setup...
    python utils/setup_connection.py
) else (
    echo 🤖 Running automated connection setup from environment variables...
    python -c "from utils.setup_connection import setup_informatica_connection, setup_database_connections; setup_informatica_connection(False); setup_database_connections(False)"
)

set SETUP_RESULT=%errorlevel%

echo.
echo =====================================================
echo CONNECTION SETUP SUMMARY
echo =====================================================

if %SETUP_RESULT% equ 0 (
    echo ✅ Connection setup completed successfully
    echo.
    echo 📋 Configured connections:
    python -c "from utils.setup_connection import list_all_connections; list_all_connections()"
) else (
    echo ⚠️  Connection setup completed with warnings
    echo Some connections may not be properly configured
)

echo.
echo 📚 NEXT STEPS:
echo 1. Test connections with: scripts\test_connections.bat
echo 2. Start Prefect server: scripts\start_prefect_server.bat
echo 3. Deploy flows: scripts\deploy_flows.bat
echo.

pause