#!/bin/bash

# Prefect Demo - Main Wrapper Script for macOS
# This is the main entry point for running the Prefect + Informatica demo

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
BOLD='\033[1m'
NC='\033[0m' # No Color

# Check if we're in the right directory
if [ ! -f "docker-compose.yml" ]; then
    echo -e "${RED}❌ Please run this script from the project root directory.${NC}"
    exit 1
fi

# Show banner
echo -e "${BLUE}${BOLD}"
echo "██████╗ ██████╗ ███████╗███████╗███████╗ ██████╗████████╗"
echo "██╔══██╗██╔══██╗██╔════╝██╔════╝██╔════╝██╔════╝╚══██╔══╝"
echo "██████╔╝██████╔╝█████╗  █████╗  █████╗  ██║        ██║   "
echo "██╔═══╝ ██╔══██╗██╔══╝  ██╔══╝  ██╔══╝  ██║        ██║   "
echo "██║     ██║  ██║███████╗██║     ███████╗╚██████╗   ██║   "
echo "╚═╝     ╚═╝  ╚═╝╚══════╝╚═╝     ╚══════╝ ╚═════╝   ╚═╝   "
echo "                                                          "
echo "    + Informatica Cloud Integration Demo for macOS       "
echo -e "${NC}"

# Function to show help
show_help() {
    echo -e "${BOLD}Usage: $0 [COMMAND]${NC}"
    echo ""
    echo -e "${BOLD}Commands:${NC}"
    echo "  start         Start the complete demo environment"
    echo "  stop          Stop and optionally clean up the demo"
    echo "  setup         Deploy flows and configure connections"
    echo "  postgres      Setup PostgreSQL-only demo (RECOMMENDED)"
    echo "  run           Execute demo flows (interactive mode)"
    echo "  results       View PostgreSQL demo results"
    echo "  health        Run comprehensive health checks"
    echo "  status        Show current system status"
    echo "  logs          View service logs"
    echo "  shell         Open a shell in the Prefect server container"
    echo "  ui            Open the Prefect UI in your browser"
    echo "  clean         Complete cleanup (remove all data)"
    echo "  help          Show this help message"
    echo ""
    echo -e "${BOLD}Quick Start (PostgreSQL Demo):${NC}"
    echo "  1. $0 start     # Start all services"
    echo "  2. $0 postgres  # Setup PostgreSQL demo with sample data"
    echo "  3. $0 run       # Run demo flows (select option 1)"
    echo "  4. $0 results   # View transformation results"
    echo ""
    echo -e "${BOLD}Monitoring:${NC}"
    echo "  • Health check: $0 health"
    echo "  • View UI: $0 ui"
    echo "  • Check logs: $0 logs [service]"
    echo ""
    echo -e "${BOLD}URLs:${NC}"
    echo "  • Prefect UI: http://localhost:4200"
    echo "  • PostgreSQL: localhost:5432"
    echo "  • Redis: localhost:6379"
}

# Function to show status
show_status() {
    echo -e "${BLUE}📊 Demo Environment Status${NC}"
    echo "=========================="
    
    if ! docker info > /dev/null 2>&1; then
        echo -e "${RED}❌ Docker is not running${NC}"
        return 1
    fi
    
    echo "🐳 Docker Services:"
    docker compose ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}" 2>/dev/null || {
        echo "   No services running"
        return 1
    }
    
    echo ""
    echo "🌐 Service Health:"
    
    # Check each service
    if curl -sf http://localhost:4200/api/health > /dev/null 2>&1; then
        echo -e "   Prefect API: ${GREEN}✅ Healthy${NC}"
    else
        echo -e "   Prefect API: ${RED}❌ Not responding${NC}"
    fi
    
    if docker compose exec -T postgres pg_isready -U prefect -d prefect > /dev/null 2>&1; then
        echo -e "   PostgreSQL: ${GREEN}✅ Ready${NC}"
    else
        echo -e "   PostgreSQL: ${RED}❌ Not ready${NC}"
    fi
    
    if docker compose exec -T redis redis-cli ping > /dev/null 2>&1; then
        echo -e "   Redis: ${GREEN}✅ Connected${NC}"
    else
        echo -e "   Redis: ${RED}❌ Not connected${NC}"
    fi
}

# Function to view logs
view_logs() {
    local service="$1"
    
    if [ -n "$service" ]; then
        echo -e "${BLUE}📋 Logs for $service:${NC}"
        docker compose logs -f "$service"
    else
        echo -e "${BLUE}📋 Available services:${NC}"
        docker compose config --services
        echo ""
        echo "Usage: $0 logs [service-name]"
        echo "   Or: docker compose logs -f [service-name]"
    fi
}

# Function to open shell
open_shell() {
    echo -e "${BLUE}🐚 Opening shell in Prefect server container...${NC}"
    echo "   Type 'exit' to return to your main shell"
    echo ""
    
    docker compose exec prefect-server bash
}

# Function to open UI
open_ui() {
    echo -e "${BLUE}🌐 Opening Prefect UI...${NC}"
    
    if ! curl -sf http://localhost:4200/api/health > /dev/null; then
        echo -e "${RED}❌ Prefect server is not running. Please run: $0 start${NC}"
        return 1
    fi
    
    if command -v open > /dev/null; then
        open http://localhost:4200
        echo "   UI opened in your default browser"
    else
        echo "   Please visit: http://localhost:4200"
    fi
}

# Function to clean everything
clean_all() {
    echo -e "${YELLOW}🧹 Complete Demo Cleanup${NC}"
    echo "This will remove ALL demo data, containers, and images."
    echo ""
    read -p "Are you absolutely sure? (type 'yes' to confirm): " -r confirm
    
    if [ "$confirm" = "yes" ]; then
        echo ""
        echo "🛑 Stopping all services..."
        docker compose down -v --rmi all 2>/dev/null || true
        
        echo "🧹 Removing demo-specific resources..."
        docker volume ls | grep prefect_demo | awk '{print $2}' | xargs -r docker volume rm 2>/dev/null || true
        docker network ls | grep prefect-network | awk '{print $1}' | xargs -r docker network rm 2>/dev/null || true
        
        echo "🗑️  Removing connection configurations..."
        rm -f "$HOME/.prefect_connections.json"
        
        echo "✅ Complete cleanup finished"
        echo "   Run '$0 start' to begin fresh"
    else
        echo "❌ Cleanup cancelled"
    fi
}

# Parse command
case "${1:-help}" in
    "start")
        if [ -f "./scripts/mac/start-demo.sh" ]; then
            ./scripts/mac/start-demo.sh
        else
            echo -e "${RED}❌ Start script not found${NC}"
            exit 1
        fi
        ;;
    "stop")
        if [ -f "./scripts/mac/stop-demo.sh" ]; then
            ./scripts/mac/stop-demo.sh
        else
            echo -e "${RED}❌ Stop script not found${NC}"
            exit 1
        fi
        ;;
    "setup")
        if [ -f "./scripts/mac/setup-flows.sh" ]; then
            ./scripts/mac/setup-flows.sh
        else
            echo -e "${RED}❌ Setup script not found${NC}"
            exit 1
        fi
        ;;
    "run")
        if [ -f "./scripts/mac/run-demo.sh" ]; then
            ./scripts/mac/run-demo.sh "${@:2}"
        else
            echo -e "${RED}❌ Run script not found${NC}"
            exit 1
        fi
        ;;
    "postgres")
        if [ -f "./scripts/mac/setup-postgres-demo.sh" ]; then
            ./scripts/mac/setup-postgres-demo.sh
        else
            echo -e "${RED}❌ PostgreSQL setup script not found${NC}"
            exit 1
        fi
        ;;
    "results")
        if [ -f "./scripts/mac/view-demo-results.sh" ]; then
            ./scripts/mac/view-demo-results.sh
        else
            echo -e "${RED}❌ Results viewer script not found${NC}"
            exit 1
        fi
        ;;
    "health")
        if [ -f "./scripts/mac/health-check.sh" ]; then
            ./scripts/mac/health-check.sh
        else
            echo -e "${RED}❌ Health check script not found${NC}"
            exit 1
        fi
        ;;
    "status")
        show_status
        ;;
    "logs")
        view_logs "$2"
        ;;
    "shell")
        open_shell
        ;;
    "ui")
        open_ui
        ;;
    "clean")
        clean_all
        ;;
    "help"|"-h"|"--help")
        show_help
        ;;
    *)
        echo -e "${RED}❌ Unknown command: $1${NC}"
        echo ""
        show_help
        exit 1
        ;;
esac