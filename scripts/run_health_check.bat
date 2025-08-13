@echo off
REM Run Comprehensive Health Check
REM Windows batch script for validating Prefect + IICS environment

echo =====================================================
echo PREFECT + INFORMATICA CLOUD HEALTH CHECK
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

REM Load environment variables
if exist ".env" (
    echo 📄 Loading environment variables...
    for /f "usebackq tokens=1,2 delims==" %%i in (".env") do (
        if not "%%i"=="" (
            if not "%%i:~0,1%"=="#" (
                set "%%i=%%j"
            )
        )
    )
) else (
    echo ⚠️  No .env file found - some checks may fail
    echo Please copy .env.example to .env and configure credentials
)

echo.
echo 🔍 Running comprehensive health check...
echo.

REM Run the health check
python utils/health_check.py
set HEALTH_RESULT=%errorlevel%

echo.
echo =====================================================
echo HEALTH CHECK SUMMARY
echo =====================================================

if %HEALTH_RESULT% equ 0 (
    echo ✅ SYSTEM STATUS: READY
    echo All systems are operational and ready for production use
    echo.
    echo 🎯 YOU CAN NOW:
    echo 1. Start Prefect services: scripts\start_prefect_server.bat
    echo 2. Deploy flows: scripts\deploy_flows.bat
    echo 3. Run demonstration flows: scripts\run_test_flow.bat
    echo.
) else if %HEALTH_RESULT% equ 2 (
    echo ⚠️  SYSTEM STATUS: PARTIAL
    echo Core systems are ready but some features may be limited
    echo.
    echo 🔧 RECOMMENDED ACTIONS:
    echo 1. Review the health check output above
    echo 2. Configure missing connections or credentials
    echo 3. Install any missing packages or drivers
    echo.
    echo 🎯 YOU CAN STILL:
    echo 1. Start Prefect services with limited functionality
    echo 2. Deploy and test basic flows
    echo.
) else (
    echo ❌ SYSTEM STATUS: NOT READY
    echo Critical issues detected that prevent normal operation
    echo.
    echo 🚨 REQUIRED ACTIONS:
    echo 1. Review the health check output above
    echo 2. Fix critical issues (Python version, Prefect installation, etc.)
    echo 3. Re-run health check after fixes
    echo.
    echo ⚠️  DO NOT PROCEED until critical issues are resolved
    echo.
)

echo 💡 TIPS:
echo - Re-run this script after making configuration changes
echo - Use setup_connections.bat to configure IICS credentials
echo - Check the docs/ folder for detailed troubleshooting guides
echo.

set /p RERUN_CHECK=Run health check again? (y/N): 
if /i "%RERUN_CHECK%"=="y" (
    echo.
    goto :eof
    call "%~f0"
)

pause