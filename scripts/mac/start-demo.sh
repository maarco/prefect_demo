#!/bin/bash

# Prefect Demo - Start Script for macOS
# This script starts the complete Prefect demo environment with Docker Compose

set -e  # Exit on any error

echo "🚀 Starting Prefect Demo Environment..."

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker Desktop first."
    exit 1
fi

# Check if required files exist
if [ ! -f "docker-compose.yml" ]; then
    echo "❌ docker-compose.yml not found. Please run this script from the project root."
    exit 1
fi

# Create .env file if it doesn't exist
if [ ! -f ".env" ]; then
    echo "📝 Creating .env file with default values..."
    cat > .env << EOF
# Informatica Cloud credentials (update with your actual credentials)
IICS_USERNAME=your_username
IICS_PASSWORD=your_password
IICS_POD_URL=https://dm-us.informaticacloud.com

# Optional: Uncomment the line below to enable pgAdmin
# COMPOSE_PROFILES=dev
EOF
    echo "⚠️  Please update .env file with your Informatica Cloud credentials"
fi

# Pull latest images
echo "📦 Pulling latest Docker images..."
docker compose pull

# Start the services
echo "🐳 Starting Docker services..."
docker compose up -d

# Wait for services to be healthy
echo "⏳ Waiting for services to be ready..."
echo "   Checking PostgreSQL..."
timeout 60 bash -c 'until docker compose exec -T postgres pg_isready -U prefect -d prefect; do sleep 2; done' || {
    echo "❌ PostgreSQL failed to start"
    exit 1
}

echo "   Checking Prefect Server..."
timeout 60 bash -c 'until curl -sf http://localhost:4200/api/health > /dev/null; do sleep 2; done' || {
    echo "❌ Prefect Server failed to start"
    exit 1
}

echo "   Checking Redis..."
timeout 30 bash -c 'until docker compose exec -T redis redis-cli ping > /dev/null; do sleep 2; done' || {
    echo "❌ Redis failed to start"
    exit 1
}

echo "✅ All services are running!"
echo ""
echo "📍 Access URLs:"
echo "   🌐 Prefect UI: http://localhost:4200"
echo "   🐘 PostgreSQL: localhost:5432 (prefect/prefect123)"
echo "   🔴 Redis: localhost:6379"

# Check if pgAdmin is enabled
if grep -q "COMPOSE_PROFILES=dev" .env 2>/dev/null; then
    echo "   🗃️  pgAdmin: http://localhost:5050 (admin@prefect.local/admin123)"
fi

echo ""
echo "🎯 Next steps:"
echo "   1. Run: ./setup-flows.sh    # Deploy flows and setup connections"
echo "   2. Run: ./run-demo.sh       # Execute demo flows"
echo "   3. Run: ./health-check.sh   # Check system health"
echo ""
echo "📊 View logs with: docker compose logs -f [service-name]"
echo "🛑 Stop demo with: ./stop-demo.sh"