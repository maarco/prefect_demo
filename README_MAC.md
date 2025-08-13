# Prefect + Informatica Cloud Demo for macOS

Complete shell script automation for running the Prefect + Informatica Cloud integration demo on macOS.

## Quick Start

1. **Start the demo environment:**
   ```bash
   ./demo.sh start
   ```

2. **Setup flows and connections:**
   ```bash
   ./demo.sh setup
   ```

3. **Run demo flows:**
   ```bash
   ./demo.sh run
   ```

4. **Check system health:**
   ```bash
   ./demo.sh health
   ```

## Available Scripts

### Main Wrapper Script
- `./demo.sh` - Main entry point with all commands

### Individual Scripts (in `scripts/mac/`)
- `start-demo.sh` - Start all Docker services
- `stop-demo.sh` - Stop services with cleanup options
- `setup-flows.sh` - Deploy flows and configure connections
- `run-demo.sh` - Execute demo flows (interactive)
- `health-check.sh` - Comprehensive system health checks

## Commands Reference

| Command | Description | Example |
|---------|-------------|---------|
| `start` | Start all services | `./demo.sh start` |
| `stop` | Stop services | `./demo.sh stop` |
| `setup` | Deploy flows & setup connections | `./demo.sh setup` |
| `run` | Execute demo flows | `./demo.sh run` |
| `health` | Run health checks | `./demo.sh health` |
| `status` | Show current status | `./demo.sh status` |
| `logs` | View service logs | `./demo.sh logs prefect-server` |
| `shell` | Open container shell | `./demo.sh shell` |
| `ui` | Open Prefect UI | `./demo.sh ui` |
| `clean` | Complete cleanup | `./demo.sh clean` |

## Running Individual Flows

The run script supports both interactive and command-line modes:

**Interactive mode:**
```bash
./demo.sh run
# Follow the menu to select flows
```

**Command-line mode:**
```bash
./demo.sh run simple     # Simple demo flow
./demo.sh run database   # Database-driven flow
./demo.sh run complex    # Complex pipeline
./demo.sh run lineage    # Lineage tracking
./demo.sh run all        # All flows in sequence
```

## Service URLs

- **Prefect UI**: http://localhost:4200
- **PostgreSQL**: localhost:5432 (prefect/prefect123)
- **Redis**: localhost:6379
- **pgAdmin** (if enabled): http://localhost:5050

## Prerequisites

- macOS with Docker Desktop installed and running
- Python 3.8+ available as `python3`
- Internet connection for Docker image downloads

## Environment Configuration

Create/edit `.env` file in the project root:

```bash
# Informatica Cloud credentials
IICS_USERNAME=your_username
IICS_PASSWORD=your_password
IICS_POD_URL=https://dm-us.informaticacloud.com

# Optional: Enable pgAdmin
COMPOSE_PROFILES=dev
```

## Data Persistence

Demo data is stored in Docker volumes:
- `prefect_demo_postgres_data` - PostgreSQL data
- `prefect_demo_prefect_data` - Prefect metadata
- `prefect_demo_prefect_logs` - Application logs
- `prefect_demo_redis_data` - Redis cache

To preserve data between sessions, use `./demo.sh stop` (keeps volumes) instead of `./demo.sh clean` (removes everything).

## Troubleshooting

### Common Issues

1. **Docker not running:**
   ```bash
   # Start Docker Desktop, then:
   ./demo.sh start
   ```

2. **Services not responding:**
   ```bash
   # Check status and restart:
   ./demo.sh status
   ./demo.sh stop
   ./demo.sh start
   ```

3. **Connection issues:**
   ```bash
   # Run health checks:
   ./demo.sh health
   
   # Reconfigure connections:
   ./demo.sh setup
   ```

4. **Port conflicts:**
   ```bash
   # Check what's using the ports:
   lsof -i :4200,5432,6379,5050
   ```

### Diagnostic Commands

```bash
# Check all service health
./demo.sh health

# View specific service logs
./demo.sh logs prefect-server
./demo.sh logs postgres
./demo.sh logs prefect-worker

# Check Docker resources
docker compose ps
docker compose top

# Access container shell
./demo.sh shell

# View flow run history
./demo.sh run status
```

### Reset Everything

For a complete fresh start:

```bash
./demo.sh clean  # Removes ALL data
./demo.sh start  # Fresh installation
./demo.sh setup  # Reconfigure everything
```

## Development Mode

For development and testing:

```bash
# Enable pgAdmin for database management
echo "COMPOSE_PROFILES=dev" >> .env
./demo.sh start

# Access pgAdmin at http://localhost:5050
# Login: admin@prefect.local / admin123
```

## Integration with Existing Prefect Setups

These scripts create an isolated demo environment that won't interfere with existing Prefect installations. The demo uses:
- Containerized Prefect server on port 4200
- Local Docker network for all services
- Separate PostgreSQL database
- Custom work pool and deployments

## Automation and CI/CD

For automated deployments:

```bash
# Non-interactive mode using environment variables
export AUTOMATED=true
export IICS_USERNAME="your_username"
export IICS_PASSWORD="your_password"

./demo.sh start
./demo.sh setup
./demo.sh run all
```

## Support

For issues with these macOS scripts:
1. Run `./demo.sh health` for diagnostics
2. Check logs with `./demo.sh logs [service]`
3. Refer to the main project documentation
4. Submit issues with the health check output

## Security Notes

- Credentials are stored locally in `~/.prefect_connections.json`
- Use environment variables for automation to avoid hardcoding secrets
- The demo uses default passwords - change for production use
- PostgreSQL and Redis are only accessible on localhost