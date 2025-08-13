#!/bin/bash

# Prefect Demo - Run Demo Flows Script for macOS
# This script provides easy ways to execute the various demo flows

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}🎯 Prefect Demo Flow Runner${NC}"
echo "=================================="

# Check if we're in the right directory
if [ ! -f "docker-compose.yml" ]; then
    echo -e "${RED}❌ docker-compose.yml not found. Please run this script from the project root.${NC}"
    exit 1
fi

# Check if Prefect server is running
echo "🔍 Checking Prefect server status..."
if ! curl -sf http://localhost:4200/api/health > /dev/null; then
    echo -e "${RED}❌ Prefect server is not running. Please run ./scripts/mac/start-demo.sh first.${NC}"
    exit 1
fi

# Set Prefect API URL
export PREFECT_API_URL="http://localhost:4200/api"

echo -e "${GREEN}✅ Prefect server is running${NC}"

# Function to run a specific flow
run_flow() {
    local deployment_name="$1"
    local description="$2"
    local parameters="$3"
    
    echo ""
    echo -e "${BLUE}🚀 Running: $description${NC}"
    echo "   Deployment: $deployment_name"
    
    if [ -n "$parameters" ]; then
        echo "   Parameters: $parameters"
        python3 -c "
import asyncio
from prefect.deployments import run_deployment

async def run_demo():
    result = await run_deployment(
        name='$deployment_name',
        parameters=$parameters,
        timeout=300
    )
    print(f'Flow run completed with state: {result.state}')
    if result.state.is_failed():
        print(f'❌ Flow failed: {result.state.message}')
        return False
    else:
        print(f'✅ Flow completed successfully')
        return True

success = asyncio.run(run_demo())
exit(0 if success else 1)
"
    else
        python3 -c "
import asyncio
from prefect.deployments import run_deployment

async def run_demo():
    result = await run_deployment(
        name='$deployment_name',
        timeout=300
    )
    print(f'Flow run completed with state: {result.state}')
    if result.state.is_failed():
        print(f'❌ Flow failed: {result.state.message}')
        return False
    else:
        print(f'✅ Flow completed successfully')
        return True

success = asyncio.run(run_demo())
exit(0 if success else 1)
"
    fi
}

# Function to show menu
show_menu() {
    echo ""
    echo -e "${YELLOW}📋 Available Demo Flows:${NC}"
    echo "  1) PostgreSQL Demo ETL    - PostgreSQL-only ETL with sample data (RECOMMENDED)"
    echo "  2) Simple Demo Flow       - Basic Informatica Cloud demonstration"
    echo "  3) Database-Driven Flow   - Database-driven job execution"
    echo "  4) Complex Pipeline       - Multi-stage pipeline with error handling"
    echo "  5) Lineage Tracking       - Data lineage tracking and analysis"
    echo "  6) Run All Flows         - Execute all flows in sequence"
    echo "  7) Health Check          - System health verification"
    echo "  8) View Flow Status      - Check recent flow runs"
    echo "  9) Open Prefect UI       - Launch web interface"
    echo "  0) Exit"
    echo ""
    echo -n "Select an option (0-9): "
}

# Function to view flow status
view_flow_status() {
    echo ""
    echo -e "${BLUE}📊 Recent Flow Runs:${NC}"
    python3 -c "
from prefect import get_client
import asyncio
from datetime import datetime, timedelta

async def get_recent_runs():
    async with get_client() as client:
        flow_runs = await client.read_flow_runs(
            limit=10,
            sort=['created']
        )
        
        if not flow_runs:
            print('No flow runs found')
            return
            
        print(f'{'Name':<20} {'State':<12} {'Created':<20} {'Duration':<10}')
        print('-' * 70)
        
        for run in flow_runs:
            duration = ''
            if run.start_time and run.end_time:
                duration = str(run.end_time - run.start_time).split('.')[0]
            elif run.start_time:
                duration = str(datetime.now(run.start_time.tzinfo) - run.start_time).split('.')[0]
            
            created = run.created.strftime('%Y-%m-%d %H:%M:%S')
            state_color = '🟢' if run.state.is_completed() else '🔴' if run.state.is_failed() else '🟡'
            
            print(f'{run.name[:19]:<20} {state_color}{run.state.type:<11} {created:<20} {duration:<10}')

asyncio.run(get_recent_runs())
"
}

# Function to run all flows
run_all_flows() {
    echo ""
    echo -e "${BLUE}🎯 Running All Demo Flows${NC}"
    echo "This will execute all flows in sequence..."
    echo ""
    
    local success_count=0
    local total_flows=4
    
    # Simple demo
    if run_flow "simple-demo" "Simple Demo Flow" ""; then
        ((success_count++))
    fi
    
    # Database-driven flow
    if run_flow "database-driven-flow" "Database-Driven Flow" "{'batch_size': 500}"; then
        ((success_count++))
    fi
    
    # Complex pipeline
    if run_flow "complex-pipeline" "Complex Pipeline" "{'parallel_execution': true}"; then
        ((success_count++))
    fi
    
    # Lineage tracking
    if run_flow "lineage-tracking" "Lineage Tracking Flow" "{'generate_reports': true}"; then
        ((success_count++))
    fi
    
    echo ""
    echo -e "${BLUE}📊 Execution Summary:${NC}"
    echo "   Successful: $success_count/$total_flows flows"
    
    if [ $success_count -eq $total_flows ]; then
        echo -e "${GREEN}✅ All flows completed successfully!${NC}"
    else
        echo -e "${YELLOW}⚠️  Some flows failed. Check the logs for details.${NC}"
    fi
}

# Function to open Prefect UI
open_ui() {
    echo ""
    echo -e "${BLUE}🌐 Opening Prefect UI...${NC}"
    
    if command -v open > /dev/null; then
        open http://localhost:4200
        echo "   UI opened in your default browser"
    else
        echo "   Please visit: http://localhost:4200"
    fi
}

# Function to run health check
run_health_check() {
    echo ""
    echo -e "${BLUE}🏥 Running Health Check...${NC}"
    
    if [ -f "./scripts/mac/health-check.sh" ]; then
        ./scripts/mac/health-check.sh
    else
        python3 utils/health_check.py
    fi
}

# Main menu loop
if [ $# -eq 0 ]; then
    # Interactive mode
    while true; do
        show_menu
        read -r choice
        
        case $choice in
            1)
                run_flow "postgres-demo-etl" "PostgreSQL Demo ETL" "{'enable_validation': true}"
                ;;
            2)
                run_flow "simple-demo" "Simple Demo Flow" ""
                ;;
            3)
                run_flow "database-driven-flow" "Database-Driven Flow" "{'batch_size': 500, 'enable_monitoring': true}"
                ;;
            4)
                run_flow "complex-pipeline" "Complex Pipeline" "{'parallel_execution': true, 'enable_monitoring': true}"
                ;;
            5)
                run_flow "lineage-tracking" "Lineage Tracking Flow" "{'track_dependencies': true, 'generate_reports': true}"
                ;;
            6)
                run_all_flows
                ;;
            7)
                run_health_check
                ;;
            8)
                view_flow_status
                ;;
            9)
                open_ui
                ;;
            0)
                echo -e "${GREEN}👋 Goodbye!${NC}"
                exit 0
                ;;
            *)
                echo -e "${RED}❌ Invalid option. Please try again.${NC}"
                ;;
        esac
        
        echo ""
        echo "Press Enter to continue..."
        read -r
    done
else
    # Command line mode
    case "$1" in
        "postgres"|"etl")
            run_flow "postgres-demo-etl" "PostgreSQL Demo ETL" "{'enable_validation': true}"
            ;;
        "simple"|"demo")
            run_flow "simple-demo" "Simple Demo Flow" ""
            ;;
        "database"|"db")
            run_flow "database-driven-flow" "Database-Driven Flow" "{'batch_size': 500}"
            ;;
        "complex"|"pipeline")
            run_flow "complex-pipeline" "Complex Pipeline" "{'parallel_execution': true}"
            ;;
        "lineage"|"tracking")
            run_flow "lineage-tracking" "Lineage Tracking Flow" "{'generate_reports': true}"
            ;;
        "all")
            run_all_flows
            ;;
        "status")
            view_flow_status
            ;;
        "health")
            run_health_check
            ;;
        "ui")
            open_ui
            ;;
        *)
            echo -e "${RED}❌ Unknown command: $1${NC}"
            echo ""
            echo "Usage: $0 [postgres|simple|database|complex|lineage|all|status|health|ui]"
            echo "   Or run without arguments for interactive mode"
            exit 1
            ;;
    esac
fi