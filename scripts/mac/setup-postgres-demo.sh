#!/bin/bash

# Prefect PostgreSQL Demo Setup Script for macOS
# This script sets up sample data and deploys the PostgreSQL-only demo flow

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}🐘 Setting up PostgreSQL Demo${NC}"
echo "================================"

# Check if we're in the right directory
if [ ! -f "docker-compose.yml" ]; then
    echo -e "${RED}❌ docker-compose.yml not found. Please run this script from the project root.${NC}"
    exit 1
fi

# Check if PostgreSQL is running
echo "🔍 Checking PostgreSQL availability..."
if ! docker compose exec -T postgres pg_isready -U prefect -d prefect > /dev/null 2>&1; then
    echo -e "${RED}❌ PostgreSQL is not running. Please run ./demo.sh start first.${NC}"
    exit 1
fi

echo -e "${GREEN}✅ PostgreSQL is ready${NC}"

# Set Prefect API URL
export PREFECT_API_URL="http://localhost:4200/api"

# Check if Prefect server is running
echo "🔍 Checking Prefect server..."
if ! curl -sf http://localhost:4200/api/health > /dev/null; then
    echo -e "${RED}❌ Prefect server is not running. Please run ./demo.sh start first.${NC}"
    exit 1
fi

echo -e "${GREEN}✅ Prefect server is ready${NC}"

# Install Python dependencies
echo "📦 Installing Python dependencies..."
python3 -m pip install --quiet -r requirements.txt psycopg2-binary pandas

# Setup sample data
echo "📊 Setting up sample data in PostgreSQL..."

# Check if sample data already exists
existing_data=$(docker compose exec -T postgres psql -U prefect -d prefect -t -c "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'demo';" 2>/dev/null | tr -d ' ' || echo "0")

if [ "$existing_data" -gt 0 ]; then
    echo -e "${YELLOW}⚠️  Sample data already exists in the demo schema.${NC}"
    read -p "Do you want to recreate the sample data? (y/N): " -r recreate
    if [[ ! $recreate =~ ^[Yy]$ ]]; then
        echo "Skipping sample data setup..."
    else
        echo "🗑️  Dropping existing demo schema..."
        docker compose exec -T postgres psql -U prefect -d prefect -c "DROP SCHEMA IF EXISTS demo CASCADE;"
        echo "📊 Creating fresh sample data..."
        docker compose exec -i postgres psql -U prefect -d prefect < sql/sample_data_setup.sql
    fi
else
    echo "📊 Creating sample data..."
    docker compose exec -i postgres psql -U prefect -d prefect < sql/sample_data_setup.sql
fi

# Verify sample data
echo "🔍 Verifying sample data..."
sales_count=$(docker compose exec -T postgres psql -U prefect -d prefect -t -c "SELECT count(*) FROM demo.raw_sales;" | tr -d ' ')
customer_count=$(docker compose exec -T postgres psql -U prefect -d prefect -t -c "SELECT count(*) FROM demo.customers;" | tr -d ' ')

echo -e "${GREEN}✅ Sample data verified:${NC}"
echo "   📈 Sales records: $sales_count"
echo "   👥 Customer records: $customer_count"

# Create work pool if it doesn't exist
echo "🏊 Setting up work pool..."
docker compose exec -T prefect-server prefect work-pool create default-process-pool --type process 2>/dev/null || {
    echo "   Work pool already exists (this is okay)"
}

# Deploy PostgreSQL demo flow
echo "🚀 Deploying PostgreSQL demo flow..."

python3 -c "
import sys
sys.path.append('.')
from flows.postgres_demo_flow import postgres_demo_flow

# Create deployment
deployment = postgres_demo_flow.to_deployment(
    name='postgres-demo-etl',
    description='PostgreSQL-only ETL demo with sample data transformations',
    tags=['demo', 'postgres', 'etl', 'simple'],
    work_pool_name='default-process-pool',
    parameters={
        'enable_validation': True,
        'batch_size': 1000
    }
)

print('✅ PostgreSQL demo flow deployment created')
"

# Test database connection from Python
echo "🧪 Testing database connection from Python..."
python3 -c "
import os
import psycopg2

# Database configuration
db_config = {
    'host': 'localhost',
    'port': 5432,
    'database': 'prefect',
    'user': 'prefect',
    'password': 'prefect123'
}

try:
    with psycopg2.connect(**db_config) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT count(*) FROM demo.raw_sales;')
            count = cur.fetchone()[0]
            print(f'✅ Python database connection successful - {count} sales records found')
except Exception as e:
    print(f'❌ Python database connection failed: {e}')
    exit(1)
"

echo ""
echo -e "${GREEN}✅ PostgreSQL demo setup completed!${NC}"
echo ""
echo "📋 What was created:"
echo "   🗄️  Demo schema with sample sales and customer data"
echo "   📊 Source tables: raw_sales, customers"
echo "   🎯 Target tables: sales_analytics, regional_summary, product_performance"
echo "   🚀 Prefect flow: postgres-demo-etl"
echo ""
echo "🎯 Next steps:"
echo "   1. Run the demo: ./demo.sh run postgres"
echo "   2. View results: ./scripts/mac/view-demo-results.sh"
echo "   3. Open Prefect UI: ./demo.sh ui"
echo ""
echo "🔍 Sample queries to explore the data:"
echo "   docker compose exec postgres psql -U prefect -d prefect"
echo "   SELECT * FROM demo.raw_sales LIMIT 5;"
echo "   SELECT * FROM demo.customers LIMIT 5;"