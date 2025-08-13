# Windows Setup Guide

Comprehensive setup guide for Prefect + Informatica Cloud integration on Windows systems.

## 🖥️ Windows System Requirements

### Supported Versions
- **Windows 10** (version 1809 or later)
- **Windows 11** (all versions)
- **Windows Server 2019** or later
- **Windows Server Core** (with PowerShell)

### System Specifications
- **RAM**: 4 GB minimum, 8 GB recommended
- **Storage**: 2 GB available disk space
- **Network**: Internet access for package installation
- **Processor**: x64 architecture required

## 🐍 Python Installation

### Option 1: Download from Python.org (Recommended)

1. **Download Python 3.9+**
   - Visit: https://www.python.org/downloads/windows/
   - Choose: "Windows installer (64-bit)" for latest Python 3.11 or 3.12
   - **Important**: Select "Add Python to PATH" during installation

2. **Verify Installation**
   ```cmd
   python --version
   pip --version
   ```

### Option 2: Microsoft Store Installation

1. Open **Microsoft Store**
2. Search for "Python"
3. Install **Python 3.11** or **Python 3.12**
4. Verify installation in Command Prompt

### Option 3: Chocolatey Package Manager

```powershell
# Install Chocolatey first (if not installed)
Set-ExecutionPolicy Bypass -Scope Process -Force
iex ((New-Object System.Net.WebClient).DownloadString('https://chocolatey.org/install.ps1'))

# Install Python
choco install python --version=3.11.5
```

## 🔧 Environment Setup

### 1. Download Project

```cmd
# Option A: Git clone (if Git is installed)
git clone <repository-url>
cd informatica-prefect-demo

# Option B: Download ZIP and extract to desired folder
```

### 2. Run Automated Installation

```cmd
# Navigate to project directory
cd path\to\informatica-prefect-demo

# Run complete installation
scripts\install.bat
```

**What this script does:**
- Checks Python version compatibility
- Creates isolated virtual environment
- Installs all required packages
- Sets up configuration templates
- Runs comprehensive health check

### 3. Configuration

```cmd
# Setup IICS credentials and connections
scripts\setup_connections.bat
```

**Required Information:**
- Informatica Cloud username
- Informatica Cloud password  
- IICS Pod URL (default: dm-us.informaticacloud.com)
- Database connection strings (optional)

## 🚀 Service Management

### Starting Services

```cmd
# Start Prefect server and worker
scripts\start_prefect_server.bat
```

This script:
- Launches Prefect server on port 4200
- Creates default work pool
- Starts background worker process
- Opens web UI automatically (optional)

### Deploying Flows

```cmd
# Deploy all demonstration flows
scripts\deploy_flows.bat
```

Available deployments:
- **informatica-demo-deployment**: Basic IICS integration
- **informatica-etl-deployment**: Complex ETL pipeline
- **informatica-lineage-deployment**: Advanced lineage tracking

### Testing System

```cmd
# Run comprehensive health check
scripts\run_health_check.bat

# Execute test flow
scripts\run_test_flow.bat
```

### Stopping Services

```cmd
# Clean shutdown of all services
scripts\stop_prefect_services.bat
```

## 🔍 Windows-Specific Features

### ODBC Driver Support

**Automatic Detection:**
The health check script automatically detects installed ODBC drivers:

```cmd
# Check available drivers
python -c "import pyodbc; print(pyodbc.drivers())"
```

**SQL Server Drivers:**
- ODBC Driver 17 for SQL Server (recommended)
- ODBC Driver 13 for SQL Server
- SQL Server Native Client 11.0

### Windows Event Integration

**Optional**: Configure Windows Event Log integration:

```cmd
# Install Windows event logging support
pip install pywin32
```

Add to `.env`:
```env
ENABLE_WINDOWS_EVENTS=true
WINDOWS_EVENT_SOURCE=PrefectDemo
```

### Windows Service Installation

**For Production**: Install as Windows Service:

```cmd
# Install NSSM (Non-Sucking Service Manager)
choco install nssm

# Create service
nssm install PrefectServer "C:\path\to\prefect_env\Scripts\prefect.exe"
nssm set PrefectServer Parameters "server start --host 0.0.0.0"
nssm set PrefectServer AppDirectory "C:\path\to\project"
nssm start PrefectServer
```

## 🛡️ Windows Security Configuration

### Firewall Rules

**Allow Prefect Server Traffic:**
```powershell
# PowerShell as Administrator
New-NetFirewallRule -DisplayName "Prefect Server" -Direction Inbound -Port 4200 -Protocol TCP -Action Allow
```

### User Permissions

**Service Account Setup:**
1. Create dedicated service account
2. Grant "Log on as a service" right
3. Assign minimum required permissions:
   - Read/write to project directory
   - Network access for IICS API calls
   - Database connection permissions

### Antivirus Exclusions

**Add exclusions for:**
- Project directory: `C:\path\to\informatica-prefect-demo\`
- Python environment: `C:\path\to\informatica-prefect-demo\prefect_env\`
- Prefect data directory: `%USERPROFILE%\.prefect\`

## 🌐 Network Configuration

### Corporate Proxy Support

**Configure proxy settings:**

```env
# Add to .env file
HTTP_PROXY=http://proxy.company.com:8080
HTTPS_PROXY=https://proxy.company.com:8080
NO_PROXY=localhost,127.0.0.1,.company.com
```

**For pip installations:**
```cmd
pip install --proxy http://proxy.company.com:8080 -r requirements.txt
```

### Corporate Certificate Management

**Trust corporate certificates:**

```python
# Add to Python code if needed
import os
import ssl
ssl._create_default_https_context = ssl._create_unverified_context
```

Or configure certificate bundle:
```env
REQUESTS_CA_BUNDLE=C:\path\to\corporate-certs.pem
```

## 💾 Database Configuration

### PostgreSQL on Windows

**Option 1: PostgreSQL Windows Installer**
```cmd
# Download from: https://www.postgresql.org/download/windows/
# Default installation creates:
# - Server on port 5432
# - pgAdmin management tool
```

**Connection String:**
```env
LINEAGE_DB_CONNECTION=postgresql://username:password@localhost:5432/lineage_db
```

### SQL Server Integration

**ODBC Driver Installation:**
1. Download "ODBC Driver 17 for SQL Server"
2. Install with default settings
3. Test connection:

```cmd
python -c "import pyodbc; pyodbc.connect('DRIVER={ODBC Driver 17 for SQL Server};SERVER=server;DATABASE=db;UID=user;PWD=pass')"
```

**Connection String:**
```env
MSSQL_DB_CONNECTION=mssql+pyodbc://user:pass@server/db?driver=ODBC+Driver+17+for+SQL+Server
```

## 🔧 Troubleshooting Windows Issues

### Common Installation Problems

**1. Python Not Found**
```cmd
# Add Python to PATH manually
setx PATH "%PATH%;C:\Python311;C:\Python311\Scripts"
# Restart Command Prompt
```

**2. Permission Errors**
```cmd
# Run Command Prompt as Administrator
# Or use --user flag for pip installs
pip install --user -r requirements.txt
```

**3. Long Path Issues**
```cmd
# Enable long paths on Windows 10/11
# Run PowerShell as Administrator
Set-ItemProperty -Path "HKLM:\SYSTEM\CurrentControlSet\Control\FileSystem" -Name "LongPathsEnabled" -Value 1
```

### Service Startup Issues

**1. Port 4200 Already in Use**
```cmd
# Find process using port
netstat -ano | find "4200"
# Kill process if needed
taskkill /PID <process-id> /F
```

**2. Worker Not Starting**
```cmd
# Check work pool exists
prefect work-pool ls
# Create if missing
prefect work-pool create --type process default-process-pool
```

**3. Database Connection Failures**
```cmd
# Test PostgreSQL connection
ping localhost
telnet localhost 5432
# Check service status
services.msc
```

### Performance Optimization

**1. Windows Defender Exclusions**
- Add project directory to exclusions
- Exclude Python processes from real-time scanning

**2. Power Management**
- Set system to "High Performance" mode
- Disable USB selective suspend

**3. Resource Monitoring**
```cmd
# Monitor resource usage
perfmon
# Or use PowerShell
Get-Process prefect, python | Format-Table -AutoSize
```

## 📋 Windows Deployment Checklist

### Pre-Deployment
- [ ] Windows version compatibility verified
- [ ] Python 3.9+ installed and in PATH
- [ ] Network connectivity to IICS confirmed
- [ ] Required ports available (4200, 5432)
- [ ] Antivirus exclusions configured
- [ ] Corporate proxy settings configured (if needed)

### Installation
- [ ] Project downloaded and extracted
- [ ] Virtual environment created successfully
- [ ] All packages installed without errors
- [ ] Health check passes with ✅ READY status
- [ ] IICS connectivity verified
- [ ] Database connections tested (if used)

### Service Configuration
- [ ] Prefect server starts and responds
- [ ] Worker connects to work pool successfully
- [ ] Web UI accessible at http://localhost:4200
- [ ] Flows deploy without errors
- [ ] Test flow execution successful

### Production Readiness
- [ ] Windows Service installation (if required)
- [ ] Firewall rules configured
- [ ] Service account permissions set
- [ ] Monitoring and alerting configured
- [ ] Backup procedures established
- [ ] Documentation provided to operations team

## 📞 Support Resources

### Windows-Specific Help

**PowerShell Commands:**
```powershell
# System information
Get-ComputerInfo | Select-Object WindowsProductName, WindowsVersion, TotalPhysicalMemory

# Network connectivity
Test-NetConnection -ComputerName dm-us.informaticacloud.com -Port 443

# Service management
Get-Service | Where-Object {$_.Name -like "*prefect*"}
```

**Event Viewer:**
- Application Logs → Look for Python/Prefect entries
- Windows Logs → System → Check for service startup issues

**Resource Monitor:**
- Task Manager → Performance tab
- Resource Monitor → Network tab for connectivity issues

### Getting Help

1. **Run Health Check**: `scripts\run_health_check.bat`
2. **Check Logs**: Prefect UI → Flow Runs → Logs
3. **Windows Event Viewer**: Look for application errors
4. **Network Diagnostics**: Test IICS connectivity
5. **Process Monitor**: Use Sysinternals tools for deep debugging

---

This Windows setup guide ensures smooth installation and operation in enterprise Windows environments with comprehensive troubleshooting support.