@echo off
REM Deploy Prefect Flows
REM Batch script to deploy all demonstration flows

echo =====================================================
echo DEPLOYING PREFECT FLOWS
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
prefect config view | find "PREFECT_API_URL" >nul
if %errorlevel% neq 0 (
    echo ❌ Cannot connect to Prefect server
    echo Please ensure Prefect server is running: scripts\start_prefect_server.bat
    pause
    exit /b 1
)

REM Verify server is accessible
curl -s http://localhost:4200/api/health >nul 2>&1
if %errorlevel% neq 0 (
    echo ❌ Prefect server is not responding
    echo Please start the server first: scripts\start_prefect_server.bat
    pause
    exit /b 1
)

echo ✅ Prefect server is accessible

echo.
echo 📦 DEPLOYING DEMONSTRATION FLOWS
echo =================================
echo.

REM Deploy basic demo flow
echo 🚀 Deploying: Informatica Demo Flow
prefect deploy flows/informatica_demo_flow.py:informatica_demo_flow --name informatica-demo-deployment --pool default-process-pool --cron "0 8 * * *"
if %errorlevel% equ 0 (
    echo ✅ Successfully deployed: informatica-demo-deployment
) else (
    echo ❌ Failed to deploy: informatica-demo-deployment
    set DEPLOYMENT_ERRORS=1
)

echo.

REM Deploy complex ETL pipeline
echo 🚀 Deploying: Informatica ETL Pipeline
prefect deploy flows/informatica_complex_pipeline.py:informatica_etl_pipeline --name informatica-etl-deployment --pool default-process-pool --cron "0 2 * * *"
if %errorlevel% equ 0 (
    echo ✅ Successfully deployed: informatica-etl-deployment
) else (
    echo ❌ Failed to deploy: informatica-etl-deployment
    set DEPLOYMENT_ERRORS=1
)

echo.

REM Deploy lineage tracking flow
echo 🚀 Deploying: Informatica Lineage Flow
prefect deploy flows/informatica_lineage_flow.py:informatica_lineage_flow --name informatica-lineage-deployment --pool default-process-pool --cron "0 6 * * *" 
if %errorlevel% equ 0 (
    echo ✅ Successfully deployed: informatica-lineage-deployment
) else (
    echo ❌ Failed to deploy: informatica-lineage-deployment
    set DEPLOYMENT_ERRORS=1
)

echo.

REM Alternative: Deploy using prefect.yaml (if available)
if exist "prefect.yaml" (
    echo 📄 Alternative: Deploying via prefect.yaml...
    prefect deploy --all
    if %errorlevel% equ 0 (
        echo ✅ YAML-based deployments successful
    ) else (
        echo ⚠️  Some YAML-based deployments may have failed
    )
)

echo.
echo =====================================================
echo DEPLOYMENT SUMMARY
echo =====================================================

REM List all deployments
echo 📋 Current deployments:
prefect deployment ls

if not defined DEPLOYMENT_ERRORS (
    echo ✅ All flows deployed successfully
    echo.
    echo 📚 AVAILABLE FLOWS:
    echo 1. informatica-demo-deployment - Basic IICS integration
    echo    Schedule: Daily at 8:00 AM
    echo 2. informatica-etl-deployment - Complex ETL pipeline  
    echo    Schedule: Daily at 2:00 AM
    echo 3. informatica-lineage-deployment - Advanced lineage tracking
    echo    Schedule: Daily at 6:00 AM
) else (
    echo ⚠️  Some deployments failed - please check the output above
)

echo.
echo 🎯 NEXT STEPS:
echo 1. View deployments in UI: http://localhost:4200/deployments
echo 2. Run a flow manually: scripts\run_test_flow.bat
echo 3. Monitor flow runs: scripts\monitor_flows.bat
echo 4. Check logs: prefect flow-run logs ^<flow-run-id^>
echo.

set /p OPEN_UI=Open deployments in Prefect UI? (Y/n): 
if /i not "%OPEN_UI%"=="n" (
    start http://localhost:4200/deployments
)

echo.
pause