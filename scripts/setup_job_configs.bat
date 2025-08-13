@echo off
REM Setup Job Configuration Database
REM Initialize SQL Server database with job configuration tables and demo data

echo =====================================================
echo SETTING UP JOB CONFIGURATION DATABASE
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
    echo ⚠️  No .env file found
    echo Please ensure .env file exists with SQL Server connection details
    echo Required: MSSQL_DB_CONNECTION
    pause
    exit /b 1
)

echo.
echo 🏗️  INITIALIZING JOB CONFIGURATION SYSTEM
echo ==========================================
echo.
echo This will create the following in your SQL Server database:
echo - job_configs table (job definitions and parameters)
echo - job_dependencies table (job workflow dependencies)
echo - job_execution_history table (execution tracking)
echo - environment_configs table (environment-specific settings)
echo.

set /p CONTINUE=Continue with database initialization? (Y/n): 
if /i "%CONTINUE%"=="n" (
    echo Setup cancelled
    exit /b 0
)

echo.
echo 📊 Testing SQL Server connectivity...
python -c "import pyodbc; import os; conn = pyodbc.connect(os.getenv('MSSQL_DB_CONNECTION')); print('✅ SQL Server connection successful'); conn.close()"
if %errorlevel% neq 0 (
    echo ❌ Failed to connect to SQL Server
    echo Please check your MSSQL_DB_CONNECTION string in .env file
    echo.
    echo Example connection string:
    echo MSSQL_DB_CONNECTION=mssql+pyodbc://username:password@server/database?driver=ODBC+Driver+17+for+SQL+Server
    echo.
    pause
    exit /b 1
)

echo ✅ SQL Server connection verified

echo.
echo 🔨 Creating database tables and demo configurations...
python -c "from utils.job_config_manager_mssql import initialize_demo_job_configs; initialize_demo_job_configs()"
if %errorlevel% neq 0 (
    echo ❌ Failed to initialize job configurations
    echo Please check the error messages above
    pause
    exit /b 1
)

echo.
echo 📋 Listing configured jobs...
python -c "
from utils.job_config_manager_mssql import JobConfigManager
import json

config_manager = JobConfigManager()
configs = config_manager.list_job_configs()

print(f'Found {len(configs)} job configurations:')
print('-' * 60)
for config in configs:
    status = '✅ Active' if config['is_active'] else '⚠️  Inactive'
    print(f'Job: {config[\"job_name\"]} ({status})')
    print(f'  Type: {config[\"job_type\"]}')
    print(f'  IICS Job ID: {config[\"iics_job_id\"]}')
    if config.get('schedule_cron'):
        print(f'  Schedule: {config[\"schedule_cron\"]}')
    print(f'  Tags: {json.dumps(config[\"tags\"])}')
    print()
"

echo.
echo =====================================================
echo JOB CONFIGURATION SETUP COMPLETE
echo =====================================================
echo.
echo ✅ Database tables created successfully
echo ✅ Demo job configurations loaded
echo ✅ Environment configurations set
echo.
echo 🎯 NEXT STEPS:
echo 1. Customize job configurations: python utils\manage_job_configs.py
echo 2. Deploy database-driven flows: scripts\deploy_flows.bat
echo 3. Test database-driven execution: scripts\run_database_flow.bat
echo.
echo 💡 MANAGEMENT COMMANDS:
echo - List all jobs: python -c "from utils.job_config_manager_mssql import JobConfigManager; print(JobConfigManager().list_job_configs())"
echo - Update job: python -c "from utils.job_config_manager_mssql import JobConfigManager; JobConfigManager().update_job_config('job-name', {'is_active': False})"
echo.

pause