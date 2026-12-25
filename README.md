# DuckLake POC
A proof-of-concept project to test **DuckLake** within a **Medallion architecture**, orchestrated by **Apache Airflow** and transformed with **dbt** and **DuckDB**.

## Tech Stack
- **Storage & Compute:** DuckDB + DuckLake
- **Transformation:** dbt (`dbt-duckdb`)
- **Orchestration:** Apache Airflow (Docker Compose)
- **Metadata DB:** PostgreSQL

## Architecture
- **Bronze:** Raw data ingestion stored as-is in DuckLake.
- **Silver:** Cleaned, deduplicated, and standardized models managed via dbt.
- **Gold:** Business-level aggregations and analytics-ready tables.

## Project Structure
```text
├── airflow/
│   └── dags/
├── dbt/
│   ├── models/
│   └── target/
|── src/
├── docker-compose.yaml     # Local Airflow & PostgreSQL setup
└── README.md
```