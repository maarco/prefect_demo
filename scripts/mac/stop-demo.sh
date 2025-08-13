#!/bin/bash

# Prefect Demo - Stop Script for macOS
# This script stops and cleans up the Prefect demo environment

set -e  # Exit on any error

echo "🛑 Stopping Prefect Demo Environment..."

# Function to confirm action
confirm() {
    read -p "$1 [y/N]: " -n 1 -r
    echo
    [[ $REPLY =~ ^[Yy]$ ]]
}

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "⚠️  Docker is not running. Nothing to stop."
    exit 0
fi

# Check if docker-compose.yml exists
if [ ! -f "docker-compose.yml" ]; then
    echo "❌ docker-compose.yml not found. Please run this script from the project root."
    exit 1
fi

# Stop services
echo "🐳 Stopping Docker services..."
docker compose down

# Ask about data cleanup
echo ""
if confirm "🗑️  Remove all data volumes (this will delete all data)?"; then
    echo "🧹 Removing data volumes..."
    docker compose down -v
    echo "✅ Data volumes removed"
else
    echo "💾 Data volumes preserved"
fi

# Ask about image cleanup
echo ""
if confirm "🖼️  Remove Docker images to free up space?"; then
    echo "🧹 Removing Docker images..."
    
    # Remove project-specific images
    docker compose down --rmi all 2>/dev/null || true
    
    # Remove dangling images
    docker image prune -f
    
    echo "✅ Images cleaned up"
else
    echo "💾 Images preserved"
fi

# Show remaining containers/volumes
echo ""
echo "📊 Remaining Docker resources:"
echo "   Containers: $(docker ps -q | wc -l | tr -d ' ') running"
echo "   Volumes: $(docker volume ls -q | wc -l | tr -d ' ') total"
echo "   Images: $(docker images -q | wc -l | tr -d ' ') total"

echo ""
echo "✅ Prefect demo environment stopped"
echo ""
echo "🚀 To start again: ./start-demo.sh"
echo "🧹 Full cleanup: docker system prune -a --volumes"