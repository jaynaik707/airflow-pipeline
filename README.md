# Airflow Setup

Apache Airflow orchestration platform running with Docker Compose.

## Prerequisites

- Docker Desktop
- Docker Compose

## Quick Start

1. **Start Airflow:**
   ```bash
   cd airflow
   docker-compose up -d
   ```

2. **Access Web UI:**
   - URL: http://localhost:8080
   - Username: `airflow`
   - Password: `airflow`

3. **Stop Airflow:**
   ```bash
   docker-compose down
   ```

## Architecture

This setup uses **LocalExecutor** with the following services:

- **postgres**: Metadata database
- **airflow-apiserver**: Web UI + REST API (port 8080)
- **airflow-scheduler**: Task scheduling and execution
- **airflow-dag-processor**: DAG file parsing (Airflow 3.0 feature)
- **airflow-triggerer**: Async/deferrable task handling
- **airflow-init**: One-time initialization (runs once, then exits)

## Directory Structure

```
airflow/
├── dags/              # Your DAG files (Python)
├── logs/              # Execution logs
├── plugins/           # Custom Airflow plugins
├── config/            # Custom configuration files
├── docker-compose.yaml
└── requirements.txt
```

## Configuration

- **Executor**: LocalExecutor (single machine)
- **Database**: PostgreSQL 13
- **Airflow Version**: 3.0.0
- **Python Version**: 3.12.10 (inside container)

## Adding DAGs

1. Create a Python file in the `dags/` folder
2. Airflow will automatically detect it within 30 seconds
3. View and trigger it in the Web UI

## Useful Commands

```bash
# View logs
docker-compose logs -f airflow-scheduler
docker-compose logs -f airflow-apiserver

# Restart a service
docker-compose restart airflow-scheduler

# Enter a container
docker-compose exec airflow-scheduler bash

# View running containers
docker-compose ps

# Clean up everything (including volumes)
docker-compose down -v
```

## Environment Variables

Create a `.env` file to customize:

```bash
AIRFLOW_UID=50000
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=airflow
```

## Notes

- This configuration is for **local development only**
- Not suitable for production without modifications
- Logs are stored in `./logs/`
- Database persists in Docker volume `postgres-db-volume`

## Next Steps

- Create your first DAG in `dags/`
- Explore Airflow UI connections and variables
- Integrate with Kafka + Spark pipeline

