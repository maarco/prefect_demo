#!/bin/bash

# Prefect Demo - Setup Flows and Connections Script for macOS
# This script deploys flows and sets up connections for the demo

set -e  # Exit on any error

echo "⚙️  Setting up Prefect flows and connections..."

# Check if we're in the right directory
if [ ! -f "docker-compose.yml" ]; then
    echo "❌ docker-compose.yml not found. Please run this script from the project root."
    exit 1
fi

# Check if Prefect server is running
echo "🔍 Checking Prefect server status..."
if ! curl -sf http://localhost:4200/api/health > /dev/null; then
    echo "❌ Prefect server is not running. Please run ./scripts/mac/start-demo.sh first."
    exit 1
fi

# Set Prefect API URL
export PREFECT_API_URL="http://localhost:4200/api"

echo "✅ Prefect server is running"

# Install Python dependencies if needed
echo "📦 Installing Python dependencies..."
python3 -m pip install --quiet -r requirements.txt

# Setup connections
echo "🔗 Setting up connections..."

# Check if running in CI/automated mode
if [ "$CI" = "true" ] || [ "$AUTOMATED" = "true" ]; then
    echo "🤖 Running in automated mode - using environment variables"
    python3 -c "
from utils.setup_connection import setup_informatica_connection, setup_database_connections
import sys

print('Setting up Informatica Cloud connection...')
iics_success = setup_informatica_connection(interactive=False)

print('Setting up database connections...')
db_success = setup_database_connections(interactive=False)

if not iics_success:
    print('⚠️  IICS connection setup failed - some flows may not work')
    print('   Please ensure IICS_USERNAME and IICS_PASSWORD are set')

sys.exit(0 if (iics_success or db_success) else 1)
"
else
    echo "👤 Running in interactive mode"
    echo "   You'll be prompted for Informatica Cloud credentials"
    echo "   Press Ctrl+C to skip if you want to configure later"
    echo ""
    
    # Give user a moment to read
    sleep 2
    
    python3 utils/setup_connection.py || {
        echo "⚠️  Connection setup was cancelled or failed"
        echo "   You can run this script again later to configure connections"
    }
fi

# Create work pool if it doesn't exist
echo "🏊 Setting up work pool..."
docker compose exec -T prefect-server prefect work-pool create default-process-pool --type process || {
    echo "   Work pool already exists or creation failed (this is usually okay)"
}

# Deploy flows
echo "🚀 Deploying flows..."

# Deploy database-driven flow
echo "   📊 Deploying database-driven flow..."
python3 -c "
import sys
sys.path.append('.')
from flows.database_driven_flow import database_flow
from prefect import serve

# Create deployment
deployment = database_flow.to_deployment(
    name='database-driven-flow',
    description='Database-driven Informatica flow with dynamic job configuration',
    tags=['demo', 'database', 'informatica'],
    work_pool_name='default-process-pool',
    parameters={
        'environment': 'demo',
        'batch_size': 1000,
        'enable_monitoring': True
    }
)

print('✅ Database flow deployment created')
"

# Deploy complex pipeline
echo "   🔄 Deploying complex pipeline..."
python3 -c "
import sys
sys.path.append('.')
from flows.informatica_complex_pipeline import complex_pipeline_flow
from prefect import serve

# Create deployment
deployment = complex_pipeline_flow.to_deployment(
    name='complex-pipeline',
    description='Complex multi-stage Informatica pipeline with error handling',
    tags=['demo', 'pipeline', 'complex'],
    work_pool_name='default-process-pool',
    parameters={
        'environment': 'demo',
        'parallel_execution': True,
        'enable_monitoring': True
    }
)

print('✅ Complex pipeline deployment created')
"

# Deploy lineage tracking flow
echo "   📈 Deploying lineage tracking flow..."
python3 -c "
import sys
sys.path.append('.')
from flows.informatica_lineage_flow import lineage_tracking_flow
from prefect import serve

# Create deployment
deployment = lineage_tracking_flow.to_deployment(
    name='lineage-tracking',
    description='Data lineage tracking and analysis flow',
    tags=['demo', 'lineage', 'tracking'],
    work_pool_name='default-process-pool',
    parameters={
        'track_dependencies': True,
        'generate_reports': True,
        'cleanup_old_data': False
    }
)

print('✅ Lineage tracking deployment created')
"

# Deploy simple demo flow
echo "   🎯 Deploying simple demo flow..."
python3 -c "
import sys
sys.path.append('.')
from flows.informatica_demo_flow import demo_flow
from prefect import serve

# Create deployment
deployment = demo_flow.to_deployment(
    name='simple-demo',
    description='Simple Informatica Cloud demonstration flow',
    tags=['demo', 'simple', 'tutorial'],
    work_pool_name='default-process-pool',
    parameters={
        'demo_mode': True,
        'verbose_logging': True
    }
)

print('✅ Simple demo deployment created')
"

# Setup job configurations
echo "🛠️  Setting up job configurations..."
python3 -c "
import sys
sys.path.append('.')
from utils.manage_job_configs import setup_demo_configurations

try:
    setup_demo_configurations()
    print('✅ Demo job configurations created')
except Exception as e:
    print(f'⚠️  Job configuration setup failed: {e}')
    print('   You can set these up manually later if needed')
"

echo ""
echo "✅ Flow setup completed!"
echo ""
echo "📋 Deployed flows:"
echo "   • database-driven-flow    - Database-driven job execution"
echo "   • complex-pipeline        - Multi-stage pipeline with error handling"
echo "   • lineage-tracking        - Data lineage tracking and analysis"
echo "   • simple-demo            - Basic Informatica Cloud demo"
echo ""
echo "🎯 Next steps:"
echo "   1. View flows in UI: http://localhost:4200"
echo "   2. Run demo flows: ./scripts/mac/run-demo.sh"
echo "   3. Check health: ./scripts/mac/health-check.sh"
echo ""
echo "🔧 Manual configuration:"
echo "   • Edit connections: python3 utils/setup_connection.py"
echo "   • Manage job configs: python3 utils/manage_job_configs.py"