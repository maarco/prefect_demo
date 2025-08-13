#!/bin/bash

# Prefect Demo - Health Check Script for macOS
# This script performs comprehensive health checks on the demo environment

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}🏥 Prefect Demo Health Check${NC}"
echo "============================="

# Check if we're in the right directory
if [ ! -f "docker-compose.yml" ]; then
    echo -e "${RED}❌ docker-compose.yml not found. Please run this script from the project root.${NC}"
    exit 1
fi

# Initialize counters
total_checks=0
passed_checks=0
failed_checks=0

# Function to run a health check
run_check() {
    local check_name="$1"
    local check_command="$2"
    local success_message="$3"
    local failure_message="$4"
    
    ((total_checks++))
    echo -n "🔍 $check_name... "
    
    if eval "$check_command" > /dev/null 2>&1; then
        echo -e "${GREEN}✅ $success_message${NC}"
        ((passed_checks++))
        return 0
    else
        echo -e "${RED}❌ $failure_message${NC}"
        ((failed_checks++))
        return 1
    fi
}

# Function to run a check with custom output
run_check_with_output() {
    local check_name="$1"
    local check_command="$2"
    
    ((total_checks++))
    echo "🔍 $check_name..."
    
    if output=$(eval "$check_command" 2>&1); then
        echo -e "${GREEN}✅ $output${NC}"
        ((passed_checks++))
        return 0
    else
        echo -e "${RED}❌ $output${NC}"
        ((failed_checks++))
        return 1
    fi
}

echo ""
echo "🐳 Docker Environment Checks"
echo "----------------------------"

run_check "Docker daemon" \
    "docker info" \
    "Docker is running" \
    "Docker is not running or not accessible"

run_check "Docker Compose availability" \
    "docker compose version" \
    "Docker Compose is available" \
    "Docker Compose is not available"

echo ""
echo "📦 Service Health Checks"
echo "------------------------"

run_check "PostgreSQL container" \
    "docker compose ps postgres | grep -q 'running'" \
    "PostgreSQL container is running" \
    "PostgreSQL container is not running"

run_check "Prefect Server container" \
    "docker compose ps prefect-server | grep -q 'running'" \
    "Prefect Server container is running" \
    "Prefect Server container is not running"

run_check "Prefect Worker container" \
    "docker compose ps prefect-worker | grep -q 'running'" \
    "Prefect Worker container is running" \
    "Prefect Worker container is not running"

run_check "Redis container" \
    "docker compose ps redis | grep -q 'running'" \
    "Redis container is running" \
    "Redis container is not running"

echo ""
echo "🌐 Service Connectivity Checks"
echo "------------------------------"

run_check "PostgreSQL connection" \
    "docker compose exec -T postgres pg_isready -U prefect -d prefect" \
    "PostgreSQL is accepting connections" \
    "PostgreSQL is not accepting connections"

run_check "Prefect API health" \
    "curl -sf http://localhost:4200/api/health" \
    "Prefect API is healthy" \
    "Prefect API is not responding"

run_check "Prefect UI accessibility" \
    "curl -sf http://localhost:4200" \
    "Prefect UI is accessible" \
    "Prefect UI is not accessible"

run_check "Redis connectivity" \
    "docker compose exec -T redis redis-cli ping" \
    "Redis is responding to ping" \
    "Redis is not responding"

echo ""
echo "📊 Database Health Checks"
echo "-------------------------"

run_check_with_output "PostgreSQL database status" \
    "docker compose exec -T postgres psql -U prefect -d prefect -c 'SELECT version();' | grep PostgreSQL | head -1"

run_check_with_output "Lineage database status" \
    "docker compose exec -T postgres psql -U prefect -d lineage_db -c 'SELECT current_database();' | grep lineage_db"

echo ""
echo "🚀 Prefect Environment Checks"
echo "-----------------------------"

# Set Prefect API URL for checks
export PREFECT_API_URL="http://localhost:4200/api"

# Install Python dependencies if needed for health check
if ! python3 -c "import prefect" > /dev/null 2>&1; then
    echo "📦 Installing Python dependencies for health check..."
    python3 -m pip install --quiet -r requirements.txt
fi

run_check_with_output "Prefect work pools" \
    "python3 -c 'import asyncio; from prefect import get_client; print(f\"Work pools: {len(asyncio.run(get_client().read_work_pools()))} configured\")'"

run_check_with_output "Prefect deployments" \
    "python3 -c 'import asyncio; from prefect import get_client; print(f\"Deployments: {len(asyncio.run(get_client().read_deployments()))} deployed\")'"

echo ""
echo "🔗 Connection Configuration Checks"
echo "----------------------------------"

if [ -f "$HOME/.prefect_connections.json" ]; then
    run_check_with_output "Configured connections" \
        "python3 -c 'from utils.setup_connection import PrefectConnectionManager; cm = PrefectConnectionManager(); conns = cm.list_connections(); print(f\"Connections: {len(conns)} configured ({list(conns.keys())})\")'"
    
    # Test IICS connection if it exists
    if python3 -c "from utils.setup_connection import PrefectConnectionManager; cm = PrefectConnectionManager(); cm.get_connection('informatica_cloud')" > /dev/null 2>&1; then
        run_check "Informatica Cloud connection test" \
            "python3 -c 'from utils.setup_connection import PrefectConnectionManager; cm = PrefectConnectionManager(); exit(0 if cm.test_connection(\"informatica_cloud\") else 1)'" \
            "IICS connection is working" \
            "IICS connection test failed"
    else
        echo -e "${YELLOW}⚠️  Informatica Cloud connection not configured${NC}"
    fi
else
    echo -e "${YELLOW}⚠️  No connections configured yet${NC}"
fi

echo ""
echo "💾 Storage and Volume Checks"
echo "----------------------------"

run_check_with_output "Docker volumes" \
    "docker volume ls | grep prefect_demo | wc -l | xargs echo 'Prefect volumes:'"

run_check_with_output "PostgreSQL data volume" \
    "docker volume inspect prefect_demo_postgres_data > /dev/null && echo 'PostgreSQL data volume exists'"

run_check_with_output "Prefect data volume" \
    "docker volume inspect prefect_demo_prefect_data > /dev/null && echo 'Prefect data volume exists'"

echo ""
echo "📋 Recent Activity Check"
echo "-----------------------"

run_check_with_output "Recent flow runs" \
    "python3 -c 'import asyncio; from prefect import get_client; runs = asyncio.run(get_client().read_flow_runs(limit=5)); print(f\"Recent runs: {len(runs)} in last queries\")'"

echo ""
echo "📊 Health Check Summary"
echo "======================"

if [ $failed_checks -eq 0 ]; then
    echo -e "${GREEN}🎉 All health checks passed! ($passed_checks/$total_checks)${NC}"
    echo -e "${GREEN}✅ Your Prefect demo environment is healthy and ready to use.${NC}"
    echo ""
    echo "🚀 Next steps:"
    echo "   • View Prefect UI: http://localhost:4200"
    echo "   • Run demo flows: ./scripts/mac/run-demo.sh"
    echo "   • Check logs: docker compose logs -f [service-name]"
else
    echo -e "${YELLOW}⚠️  Health check completed with issues:${NC}"
    echo -e "   ✅ Passed: $passed_checks/$total_checks checks"
    echo -e "   ❌ Failed: $failed_checks/$total_checks checks"
    echo ""
    echo -e "${YELLOW}🔧 Troubleshooting suggestions:${NC}"
    
    if ! docker info > /dev/null 2>&1; then
        echo "   • Start Docker Desktop"
    fi
    
    if ! curl -sf http://localhost:4200/api/health > /dev/null 2>&1; then
        echo "   • Restart services: ./scripts/mac/stop-demo.sh && ./scripts/mac/start-demo.sh"
    fi
    
    echo "   • Check logs: docker compose logs"
    echo "   • Verify .env configuration"
    echo "   • Run setup: ./scripts/mac/setup-flows.sh"
fi

echo ""
echo "📈 System Resource Usage"
echo "-----------------------"

echo "Docker containers:"
docker compose ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}"

echo ""
echo "Docker resource usage:"
docker stats --no-stream --format "table {{.Container}}\t{{.CPUPerc}}\t{{.MemUsage}}"

exit $failed_checks