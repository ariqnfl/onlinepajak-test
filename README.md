# OnlinePajak Data Engineering Take-Home Test

Welcome! This repository contains the solution for the Senior Data Engineer take-home assessment.

It implements a modern ELT (Extract, Load, Transform) data pipeline to ingest daily student, attendance, and assessment records into Snowflake, transforming them via dbt, and orchestrating everything using Apache Airflow in Docker.

## 📖 Full Documentation
The complete, detailed overview of the architecture, design choices, data lineage, and diagrams can be found in **[Documentation.md](Documentation.md)**.

## 🚀 Quick Start (Docker)
To run the automated Airflow pipeline locally:
```bash
# 1. Initialize Airflow metadata DB and admin user
docker compose up airflow-init

# 2. Start the services
docker compose up -d airflow-webserver airflow-scheduler

# 3. Access the Airflow UI (login: admin / admin)
# Navigate to http://localhost:8090
```

## 🛠 Tech Stack
- **Python / Pandas**: Incremental watermark-based Data Ingestion
- **dbt-snowflake**: 3-layer Medallion SQL Data Transformation
- **Snowflake**: Cloud Data Warehouse
- **Apache Airflow**: Workflow Orchestration
- **Docker**: Containerized reproducible environment
