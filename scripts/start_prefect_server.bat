@echo off
REM Start Prefect Server and Worker
REM Windows Batch Script for running Prefect services

echo =====================================================
echo STARTING PREFECT SERVER AND WORKER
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
)

REM Check if Prefect server is already running
echo 🔍 Checking if Prefect server is already running...
netstat -an | find "4200" >nul
if %errorlevel% equ 0 (
    echo ✅ Prefect server appears to be running on port 4200
    set /p RESTART_SERVER=Restart server? (y/N): 
    if /i "%RESTART_SERVER%"=="y" (
        echo 🔄 Stopping existing server...
        taskkill /f /im "prefect.exe" 2>nul
        timeout /t 3 >nul
    ) else (
        echo ⏭️  Skipping server startup
        goto :start_worker
    )
) else (
    echo 📊 No existing Prefect server detected
)

REM Start Prefect server
echo 🚀 Starting Prefect server...
echo 📝 Server will be available at: http://localhost:4200
echo.

start "Prefect Server" cmd /k "prefect_env\Scripts\activate.bat && prefect server start --host 0.0.0.0 --port 4200"

REM Wait for server to start
echo ⏳ Waiting for server to initialize...
timeout /t 10 >nul

REM Verify server is running
:check_server
netstat -an | find "4200" >nul
if %errorlevel% neq 0 (
    echo ⏳ Server still starting, waiting...
    timeout /t 5 >nul
    goto :check_server
)

echo ✅ Prefect server is now running
echo 🌐 Web UI available at: http://localhost:4200

:start_worker
echo.
echo 🏗️  Starting Prefect worker...

REM Create work pool if it doesn't exist
prefect work-pool create --type process default-process-pool 2>nul

REM Start worker in new window
start "Prefect Worker" cmd /k "prefect_env\Scripts\activate.bat && prefect worker start --pool default-process-pool --name informatica-worker"

echo ✅ Prefect worker started for work pool: default-process-pool

echo.
echo =====================================================
echo PREFECT SERVICES STARTED SUCCESSFULLY
echo =====================================================
echo.
echo 🌐 Prefect UI: http://localhost:4200
echo 🏊 Active Work Pool: default-process-pool
echo 👷 Worker: informatica-worker
echo.
echo 📋 AVAILABLE ACTIONS:
echo 1. Open Prefect UI in browser: start http://localhost:4200
echo 2. Deploy flows: scripts\deploy_flows.bat
echo 3. Run health check: scripts\run_health_check.bat
echo 4. Stop services: scripts\stop_prefect_services.bat
echo.

set /p OPEN_UI=Open Prefect UI in browser? (Y/n): 
if /i not "%OPEN_UI%"=="n" (
    start http://localhost:4200
)

echo.
echo Press any key to continue (services will keep running)...
pause >nul