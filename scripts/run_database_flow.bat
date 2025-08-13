@echo off
REM Run Database-Driven Flow
REM Execute flows using database-stored job configurations

echo =====================================================
echo RUNNING DATABASE-DRIVEN PREFECT FLOW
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

REM Check database connectivity
echo 🔍 Testing SQL Server connectivity...
python -c "import pyodbc; import os; pyodbc.connect(os.getenv('MSSQL_DB_CONNECTION')); print('✅ SQL Server connection successful')"
if %errorlevel% neq 0 (
    echo ❌ Failed to connect to SQL Server
    echo Please ensure MSSQL_DB_CONNECTION is properly configured in .env
    pause
    exit /b 1
)

echo ✅ SQL Server connection verified

REM List available job configurations
echo.
echo 📋 AVAILABLE JOB CONFIGURATIONS:
echo ================================
python -c "
from utils.job_config_manager_mssql import JobConfigManager
import json

try:
    config_manager = JobConfigManager()
    configs = config_manager.list_job_configs(is_active=True)
    
    if configs:
        print('Active job configurations:')
        for i, config in enumerate(configs, 1):
            schedule = config.get('schedule_cron', 'No schedule')
            print(f'{i}. {config[\"job_name\"]} ({config[\"job_type\"]})')
            print(f'   IICS Job ID: {config[\"iics_job_id\"]}')
            print(f'   Schedule: {schedule}')
            print()
    else:
        print('No active job configurations found')
        print('Run scripts\\setup_job_configs.bat to initialize demo configurations')
except Exception as e:
    print(f'Error loading configurations: {e}')
    exit(1)
"

if %errorlevel% neq 0 (
    echo.
    echo ❌ Failed to load job configurations
    echo Please run: scripts\setup_job_configs.bat
    pause
    exit /b 1
)

echo 🎯 SELECT JOB TO EXECUTE:
echo.
set /p JOB_CHOICE=Enter job name (or press Enter for 'informatica-demo-basic'): 

if "%JOB_CHOICE%"=="" (
    set JOB_NAME=informatica-demo-basic
) else (
    set JOB_NAME=%JOB_CHOICE%
)

echo.
echo 🚀 EXECUTING DATABASE-DRIVEN FLOW
echo =================================
echo Job Name: %JOB_NAME%
echo.

REM Check if deployment exists, if not create it
echo 🔍 Checking for existing deployment...
prefect deployment ls | find "database-driven-deployment" >nul
if %errorlevel% neq 0 (
    echo 📦 Creating database-driven deployment...
    python -c "
from flows.database_driven_flow import database_driven_informatica_flow
database_driven_informatica_flow.serve(
    name='database-driven-deployment',
    parameters={'job_name': 'informatica-demo-basic'},
    tags=['informatica', 'database-driven', 'dynamic']
)
" --detach
    
    echo ⏳ Waiting for deployment registration...
    timeout /t 5 >nul
)

REM Optional: Set runtime parameters
set /p USE_PARAMS=Override parameters from database config? (y/N): 
if /i "%USE_PARAMS%"=="y" (
    echo.
    echo 📝 Enter runtime parameters (JSON format):
    echo Example: {"custom_param": "value", "timeout": 1800}
    set /p RUNTIME_PARAMS=Parameters: 
    
    if not "%RUNTIME_PARAMS%"=="" (
        set PARAM_FLAG=--params "{\"job_name\": \"%JOB_NAME%\", \"runtime_parameters\": %RUNTIME_PARAMS%}"
    ) else (
        set PARAM_FLAG=--params "{\"job_name\": \"%JOB_NAME%\"}"
    )
) else (
    set PARAM_FLAG=--params "{\"job_name\": \"%JOB_NAME%\"}"
)

echo.
echo ⏳ Starting database-driven flow execution...
echo 📊 Monitor progress: http://localhost:4200/flow-runs
echo.

REM Execute the flow with database configuration
if defined PARAM_FLAG (
    prefect deployment run database-driven-deployment %PARAM_FLAG% --watch
) else (
    prefect deployment run database-driven-deployment --params "{\"job_name\": \"%JOB_NAME%\"}" --watch
)

set FLOW_RESULT=%errorlevel%

echo.
echo =====================================================
echo DATABASE-DRIVEN FLOW EXECUTION SUMMARY
echo =====================================================

if %FLOW_RESULT% equ 0 (
    echo ✅ Flow execution completed successfully!
    echo.
    echo 🎉 DATABASE-DRIVEN SYSTEM VERIFICATION PASSED
    echo Your job configuration system is working correctly.
    echo.
    echo 📊 View execution details:
    echo - Execution history in database
    echo - Flow runs: http://localhost:4200/flow-runs
    echo - Job config management: python utils\manage_job_configs.py
    echo.
) else (
    echo ❌ Flow execution failed or was cancelled
    echo.
    echo 🔧 TROUBLESHOOTING:
    echo 1. Check job configuration: python utils\manage_job_configs.py
    echo 2. Verify IICS credentials in .env file
    echo 3. Ensure IICS job ID is correct in database
    echo 4. Check SQL Server connection
    echo 5. Review Prefect UI for detailed logs: http://localhost:4200
    echo.
)

echo 🔗 USEFUL COMMANDS:
echo - Manage configurations: python utils\manage_job_configs.py
echo - View execution history: python -c "from utils.job_config_manager_mssql import JobConfigManager; print(JobConfigManager().get_execution_history())"
echo - Update job config: python utils\manage_job_configs.py
echo - List all jobs: python -c "from utils.job_config_manager_mssql import JobConfigManager; [print(f'{c[\"job_name\"]} - {c[\"job_type\"]}') for c in JobConfigManager().list_job_configs()]"
echo.

set /p VIEW_FLOW_RUNS=Open flow runs in Prefect UI? (Y/n): 
if /i not "%VIEW_FLOW_RUNS%"=="n" (
    start http://localhost:4200/flow-runs
)

echo.
pause