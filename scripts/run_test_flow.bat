@echo off
REM Run Test Flow
REM Execute a demonstration flow to verify the system is working

echo =====================================================
echo RUNNING PREFECT TEST FLOW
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

REM Check if Prefect server is running
echo 🔍 Checking Prefect server connectivity...
curl -s http://localhost:4200/api/health >nul 2>&1
if %errorlevel% neq 0 (
    echo ❌ Prefect server is not responding
    echo Please start the server first: scripts\start_prefect_server.bat
    pause
    exit /b 1
)

echo ✅ Prefect server is accessible

REM List available deployments
echo.
echo 📋 Available deployments:
prefect deployment ls

echo.
echo 🎯 SELECT TEST FLOW TO RUN:
echo 1. Informatica Demo Flow (basic IICS integration test)
echo 2. Informatica ETL Pipeline (complex multi-job pipeline)
echo 3. Informatica Lineage Flow (lineage tracking demonstration)
echo 4. Custom deployment
echo.

set /p FLOW_CHOICE=Enter your choice (1-4): 

if "%FLOW_CHOICE%"=="1" (
    set DEPLOYMENT_NAME=informatica-demo-deployment
    set FLOW_DESCRIPTION=Informatica Demo Flow
) else if "%FLOW_CHOICE%"=="2" (
    set DEPLOYMENT_NAME=informatica-etl-deployment
    set FLOW_DESCRIPTION=Informatica ETL Pipeline
) else if "%FLOW_CHOICE%"=="3" (
    set DEPLOYMENT_NAME=informatica-lineage-deployment
    set FLOW_DESCRIPTION=Informatica Lineage Flow
) else if "%FLOW_CHOICE%"=="4" (
    set /p DEPLOYMENT_NAME=Enter deployment name: 
    set FLOW_DESCRIPTION=Custom Flow
) else (
    echo ❌ Invalid choice, defaulting to Informatica Demo Flow
    set DEPLOYMENT_NAME=informatica-demo-deployment
    set FLOW_DESCRIPTION=Informatica Demo Flow
)

echo.
echo 🚀 Running: %FLOW_DESCRIPTION%
echo 📦 Deployment: %DEPLOYMENT_NAME%
echo.

REM Optional: Set custom parameters
set /p USE_CUSTOM_PARAMS=Use custom parameters? (y/N): 
if /i "%USE_CUSTOM_PARAMS%"=="y" (
    echo 📝 Enter custom parameters (JSON format):
    echo Example: {"job_id": "your-job-id-here"}
    set /p CUSTOM_PARAMS=Parameters: 
    if not "%CUSTOM_PARAMS%"=="" (
        set PARAM_FLAG=--params "%CUSTOM_PARAMS%"
    )
)

REM Run the flow with monitoring
echo ⏳ Starting flow run with real-time monitoring...
echo 📊 You can also monitor in the UI: http://localhost:4200/flow-runs
echo.

if defined PARAM_FLAG (
    prefect deployment run %DEPLOYMENT_NAME% %PARAM_FLAG% --watch
) else (
    prefect deployment run %DEPLOYMENT_NAME% --watch
)

set FLOW_RESULT=%errorlevel%

echo.
echo =====================================================
echo FLOW EXECUTION SUMMARY
echo =====================================================

if %FLOW_RESULT% equ 0 (
    echo ✅ Flow execution completed successfully!
    echo.
    echo 🎉 SYSTEM VERIFICATION PASSED
    echo Your Prefect + Informatica Cloud integration is working correctly.
    echo.
    echo 📊 View detailed results:
    echo - Flow runs: http://localhost:4200/flow-runs
    echo - Logs: Available in Prefect UI or via CLI
    echo.
) else (
    echo ❌ Flow execution failed or was cancelled
    echo.
    echo 🔧 TROUBLESHOOTING:
    echo 1. Check the error messages above
    echo 2. Verify IICS credentials in .env file
    echo 3. Ensure IICS job IDs are correct
    echo 4. Run health check: scripts\run_health_check.bat
    echo 5. Check Prefect UI for detailed logs: http://localhost:4200
    echo.
)

echo 🔗 USEFUL COMMANDS:
echo - View recent flow runs: prefect flow-run ls --limit 10
echo - Get flow run logs: prefect flow-run logs ^<flow-run-id^>
echo - Re-run failed flow: prefect deployment run %DEPLOYMENT_NAME%
echo.

set /p VIEW_FLOW_RUNS=Open flow runs in Prefect UI? (Y/n): 
if /i not "%VIEW_FLOW_RUNS%"=="n" (
    start http://localhost:4200/flow-runs
)

echo.
pause