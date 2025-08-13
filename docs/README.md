# Prefect + Informatica Cloud Demo

This project demonstrates modern workflow orchestration using **Prefect 3.0** with **Informatica Intelligent Cloud Services (IICS)** integration, specifically designed for Windows organizations transitioning from Apache Airflow.

## 🎯 Project Overview

This demonstration replaces the original Airflow-based orchestration with a fully compatible Prefect 3.0 implementation, providing:

- **Native Windows Support**: Optimized for Windows environments with comprehensive batch scripts
- **Informatica Cloud Integration**: Full REST API integration with IICS for job management
- **Modern Architecture**: Leverages Prefect 3.0's event-driven, high-performance orchestration
- **Data Lineage Tracking**: Advanced lineage capture and visualization capabilities
- **Comprehensive Monitoring**: Built-in health checks and system validation

## 🏗️ Architecture Overview

### Core Components

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   Prefect UI    │    │  Prefect Server  │    │ PostgreSQL DB   │
│  (Port 4200)    │◄──►│   (API/Web)      │◄──►│ (Metadata)      │
└─────────────────┘    └──────────────────┘    └─────────────────┘
                                │
                                ▼
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│ Prefect Worker  │◄──►│   Flow Executor  │◄──►│ Informatica     │
│   (Process)     │    │    (Tasks)       │    │ Cloud (IICS)    │
└─────────────────┘    └──────────────────┘    └─────────────────┘
```

### Flow Architecture

**Three-Phase IICS Integration Pattern**:
1. **Authentication Phase**: Secure session establishment with IICS REST API
2. **Job Execution Phase**: Trigger and manage Informatica Cloud jobs
3. **Monitoring Phase**: Real-time status tracking with comprehensive logging

## 🚀 Quick Start

### Prerequisites

- **Windows 10/11** or **Windows Server 2019+**
- **Python 3.9+** installed and in PATH
- **Informatica Cloud** account with valid credentials
- **Internet Connection** for package installation

### 1. Installation

```bash
# Clone or download this project
cd path\to\project

# Run complete installation
scripts\install.bat
```

The installation script will:
- Create a Python virtual environment
- Install all required packages (Prefect 3.0, drivers, utilities)
- Setup configuration templates
- Run system health checks

### 2. Configuration

```bash
# Setup connections interactively
scripts\setup_connections.bat

# Or manually edit .env file with your credentials
copy .env.example .env
# Edit .env with your IICS credentials
```

Required environment variables:
```env
IICS_USERNAME=your-informatica-username
IICS_PASSWORD=your-informatica-password
IICS_POD_URL=https://dm-us.informaticacloud.com
```

### 3. Start Services

```bash
# Start Prefect server and worker
scripts\start_prefect_server.bat
```

This opens:
- **Prefect UI**: http://localhost:4200
- **Background Worker**: Monitoring for flow execution requests

### 4. Deploy Flows

```bash
# Deploy all demonstration flows
scripts\deploy_flows.bat
```

### 5. Test Integration

```bash
# Run a test flow to verify everything works
scripts\run_test_flow.bat
```

## 📊 Available Flows

### 1. Basic Demo Flow (`informatica_demo_flow.py`)
- **Purpose**: Simple IICS job execution demonstration
- **Schedule**: Daily at 8:00 AM
- **Use Case**: Basic connectivity and job triggering test

```python
# Authentication → Job Trigger → Status Monitor
auth_data = authenticate_iics()
job_data = trigger_iics_job(auth_data, job_id)
final_status = check_job_status(auth_data, job_data)
```

### 2. ETL Pipeline Flow (`informatica_complex_pipeline.py`)
- **Purpose**: Multi-job ETL pipeline with dependencies
- **Schedule**: Daily at 2:00 AM  
- **Use Case**: Complex data processing workflows

```python
# Extract → Transform → Load pipeline
extract_result = trigger_extract_job(auth_data, extract_job_id)
transform_result = trigger_transform_job(auth_data, transform_job_id)  
load_result = trigger_load_job(auth_data, load_job_id)
```

### 3. Lineage Tracking Flow (`informatica_lineage_flow.py`)
- **Purpose**: Advanced data lineage capture and storage
- **Schedule**: Daily at 6:00 AM
- **Use Case**: Compliance and data governance tracking

## 🔧 Configuration Options

### Environment Variables

```env
# Core Prefect Configuration
PREFECT_API_URL=http://localhost:4200/api
PREFECT_LOGGING_LEVEL=INFO

# Informatica Cloud Settings  
IICS_USERNAME=your-username
IICS_PASSWORD=your-password
IICS_POD_URL=https://dm-us.informaticacloud.com

# Database Connections (Optional)
LINEAGE_DB_CONNECTION=postgresql://user:pass@localhost/lineage_db
MSSQL_DB_CONNECTION=mssql+pyodbc://user:pass@server/db?driver=ODBC+Driver+17+for+SQL+Server

# Advanced Settings
ENABLE_DETAILED_LOGGING=true
LOG_LEVEL=INFO
```

### Prefect Configuration (`prefect.yaml`)

```yaml
deployments:
  - name: informatica-demo-flow
    schedule:
      cron: "0 8 * * *"
      timezone: "America/New_York"
    work_pool:
      name: "default-process-pool"
    parameters:
      job_id: "your-job-id-here"
```

## 🐳 Docker Deployment

For containerized deployment:

```bash
# Start all services with Docker Compose
docker-compose up -d

# Check service status
docker-compose ps

# View logs
docker-compose logs prefect-server
docker-compose logs prefect-worker
```

**Services included**:
- Prefect Server (UI + API)
- Prefect Worker (Job Executor)
- PostgreSQL (Metadata + Lineage)
- Redis (Caching)
- pgAdmin (Database Management)

## 🩺 Health Monitoring

### Comprehensive Health Check

```bash
# Run full system validation
scripts\run_health_check.bat
```

**Validated Components**:
- Python version compatibility (3.9+)
- Prefect 3.0 installation and configuration
- Required Python packages
- IICS connectivity and authentication
- Database connections (PostgreSQL, SQL Server)
- Windows ODBC drivers

### Health Check Status Levels

- **✅ READY**: All systems operational, production-ready
- **⚠️ PARTIAL**: Core functionality available, some features limited  
- **❌ NOT READY**: Critical issues require resolution

## 📈 Monitoring and Observability

### Prefect UI Dashboard
- **URL**: http://localhost:4200
- **Features**: Flow runs, schedules, logs, metrics
- **Real-time**: Live flow execution monitoring

### Flow Run Monitoring

```bash
# List recent flow runs
prefect flow-run ls --limit 10

# Get detailed logs
prefect flow-run logs <flow-run-id>

# Monitor active runs
prefect flow-run watch <flow-run-id>
```

### Data Lineage Tracking

When enabled, the system captures:
- **Source Systems**: Database connections, file sources
- **Target Systems**: Data warehouse destinations  
- **Transformations**: Column mappings, business rules
- **Execution Metrics**: Row counts, duration, success rates

## 🔒 Security Considerations

### Credential Management
- Environment variables for sensitive data
- Local connection storage with restricted access
- Secure session management with IICS APIs

### Network Security  
- API communication over HTTPS
- Configurable timeouts and retry policies
- Error handling without credential exposure

### Access Control
- Prefect UI authentication (configurable)
- Role-based access to deployment management
- Audit logging for administrative actions

## 🆚 Migration from Airflow

### Key Differences

| Feature | Airflow | Prefect 3.0 |
|---------|---------|-------------|
| **Architecture** | Scheduler + Executor | Event-driven, serverless-ready |
| **Performance** | Traditional polling | 10x faster, real-time |
| **UI/UX** | Basic web interface | Modern, intuitive dashboard |
| **Windows Support** | Limited/complex | Native, first-class |
| **API** | REST API | Modern REST + GraphQL |
| **Development** | DAG-based | Flow-based, more Pythonic |

### Migration Benefits

- **Simplified Setup**: No complex executor/scheduler configuration
- **Better Performance**: Significant speed improvements in flow execution
- **Modern Development**: Cleaner Python code, better testing support
- **Native Windows**: Designed for Windows enterprise environments
- **Enhanced Monitoring**: Superior observability and debugging

## 🛠️ Troubleshooting

### Common Issues

**1. IICS Authentication Failures**
```bash
# Check credentials and connectivity
scripts\run_health_check.bat

# Test connection manually
python -c "from utils.health_check import HealthChecker; HealthChecker().check_iics_connectivity()"
```

**2. Prefect Server Connection Issues**
```bash
# Verify server is running
curl http://localhost:4200/api/health

# Check port availability
netstat -an | find "4200"

# Restart services
scripts\stop_prefect_services.bat
scripts\start_prefect_server.bat
```

**3. Flow Execution Failures**
```bash
# Check worker status
prefect worker ls

# Review flow run logs
prefect flow-run logs --name informatica-demo-deployment
```

**4. Database Connection Issues**
```bash
# Test PostgreSQL connection
python -c "import psycopg2; psycopg2.connect('postgresql://user:pass@localhost/db')"

# Test SQL Server connection  
python -c "import pyodbc; pyodbc.connect('connection-string')"
```

### Support Resources

- **Health Check Script**: `scripts\run_health_check.bat`
- **Log Files**: Available in Prefect UI and via CLI
- **Configuration Validation**: Built into setup scripts
- **Connection Testing**: Automated in setup process

## 📚 Advanced Usage

### Custom Flow Development

```python
from prefect import flow, task
from utils.data_lineage_tracker import track_data_lineage_prefect

@task
def my_custom_task():
    # Your custom logic here
    return "Task completed"

@flow
def my_custom_flow():
    result = my_custom_task()
    # Optional: Track lineage
    return result

# Deploy the flow
my_custom_flow.serve(name="custom-deployment")
```

### Extending IICS Integration

```python
# Add new IICS operations
@task
def trigger_data_quality_job(session_data: Dict[str, str], dq_job_id: str):
    # Custom DQ job triggering logic
    pass

@task  
def get_job_metadata(session_data: Dict[str, str], job_id: str):
    # Retrieve job configuration and metadata
    pass
```

### Custom Lineage Tracking

```python
from utils.data_lineage_tracker import DataLineageTracker

@task
def custom_lineage_task():
    tracker = DataLineageTracker()
    
    # Create custom lineage record
    lineage_data = {
        'job_name': 'custom-job',
        'source_systems': [...],
        'target_systems': [...],
        'transformation_logic': {...}
    }
    
    tracker.store_lineage_record(lineage_data)
```

## 🤝 Contributing

### Development Setup

```bash
# Clone repository
git clone <repository-url>
cd informatica-prefect-demo

# Install development dependencies
pip install -r requirements-dev.txt

# Run tests
pytest

# Run linting
flake8 flows/ utils/
```

### Adding New Features

1. **Create Feature Branch**
2. **Add Flow/Task Implementation**
3. **Update Documentation**  
4. **Add Tests**
5. **Update Health Checks** (if needed)
6. **Submit Pull Request**

## 📋 Support

### System Requirements
- **OS**: Windows 10/11, Windows Server 2019+
- **Python**: 3.9+ with pip
- **Memory**: 4GB+ recommended
- **Storage**: 2GB+ available space
- **Network**: Internet access for package installation

### Getting Help

1. **Check Health Status**: `scripts\run_health_check.bat`
2. **Review Logs**: Prefect UI → Flow Runs → Logs
3. **Validate Configuration**: `scripts\setup_connections.bat`
4. **Test Connectivity**: Built-in connection testing tools

---

**🎉 Congratulations!** You now have a modern, high-performance workflow orchestration system with native Windows support and powerful Informatica Cloud integration capabilities.