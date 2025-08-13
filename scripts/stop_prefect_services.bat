@echo off
REM Stop Prefect Services
REM Cleanly shutdown Prefect server and workers

echo =====================================================
echo STOPPING PREFECT SERVICES
echo =====================================================
echo.

REM Stop all Prefect processes
echo 🛑 Stopping Prefect server and workers...

REM Kill Prefect server processes
taskkill /f /im "prefect.exe" 2>nul
if %errorlevel% equ 0 (
    echo ✅ Prefect processes terminated
) else (
    echo ℹ️  No Prefect processes found running
)

REM Kill Python processes that might be running Prefect
taskkill /f /im "python.exe" /fi "WINDOWTITLE eq Prefect Server" 2>nul
taskkill /f /im "python.exe" /fi "WINDOWTITLE eq Prefect Worker" 2>nul

REM Wait a moment for processes to terminate
timeout /t 2 >nul

REM Check if port 4200 is still in use
echo 🔍 Checking if services are stopped...
netstat -an | find "4200" >nul
if %errorlevel% equ 0 (
    echo ⚠️  Port 4200 is still in use
    echo Some processes may still be running
    
    set /p FORCE_KILL=Force kill processes using port 4200? (y/N): 
    if /i "%FORCE_KILL%"=="y" (
        REM Find and kill process using port 4200
        for /f "tokens=5" %%i in ('netstat -ano ^| find "4200" ^| find "LISTENING"') do (
            echo Killing process %%i
            taskkill /f /pid %%i 2>nul
        )
    )
) else (
    echo ✅ Port 4200 is now free
)

REM Close any command windows with Prefect titles
taskkill /f /fi "WINDOWTITLE eq Prefect Server" 2>nul
taskkill /f /fi "WINDOWTITLE eq Prefect Worker" 2>nul

echo.
echo =====================================================
echo SHUTDOWN COMPLETE
echo =====================================================
echo.
echo ✅ Prefect services have been stopped
echo.
echo 🎯 TO RESTART SERVICES:
echo 1. Run: scripts\start_prefect_server.bat
echo 2. Or run individual components as needed
echo.
echo ℹ️  NOTE: Any running flows will be interrupted
echo Active deployments and configuration remain intact
echo.

pause