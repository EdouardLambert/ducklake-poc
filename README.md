# DuckLake POC
A proof-of-concept project to test [**DuckLake**](https://github.com/duckdb/ducklake) within a *Medallion architecture*, orchestrated by [Apache Airflow](https://github.com/apache/airflow) and transformed with [dbt](https://github.com/dbt-labs/dbt) and [DuckDB](https://github.com/duckdb/duckdb).
It also includes an [Apache Superset](https://github.com/apache/superset) setup to register the lakehouse as a read-only database connection.

## Tech Stack
- **Storage & Compute:** DuckDB + DuckLake
- **Transformation:** dbt (`dbt-duckdb`)
- **Orchestration:** Apache Airflow (Docker Compose)
- **Source DB:** PostgreSQL
- **Metadata**: DuckLake metadata file (metadata.ducklake)
- **BI**: Apache Superset (read-only database connection)


## Architecture
- **Bronze:** Raw data ingestion stored as-is in a bronze/ folder.
- **Silver:** Cleaned, deduplicated, and standardized models managed via dbt stored in DuckLake.
- **Gold:** Business-level aggregations and analytics-ready tables stored in DuckLake.


## Configuration
Create a `.env` file at the project root from `.env.example`, then fill in its values.


## Inspecting DuckLake in DBeaver
This setup exposes both the catalog metadata (`metadata`) and the Lakehouse tables (`datalake`) inside a single read-only DBeaver connection.

### Initialize the DuckLake Extension (One-Time Setup)
Before configuring the connection, initialize the DuckLake extension by running these statements once in a DBeaver SQL editor:
```sql
INSTALL ducklake;
LOAD ducklake;
```
If `INSTALL ducklake` fails, update `duckdb_jdbc` under **Edit Connection → Driver Settings → Libraries**.

### 1. Create the Connection
1. Go to **Database → New Database Connection → DuckDB**.
2. Set **Path** to the `metadata.ducklake` file.
3. Open **Driver properties** and set `duckdb.read_only` to `true` (prevents locking Airflow/dbt).

### 2. Configure Bootstrap Queries
Go to **Connection settings → Initialization → Bootstrap Queries → Configure**, then add these statements:
```sql
ATTACH 'ducklake:<metadata.ducklake_path>' AS datalake (DATA_PATH '<data_dir_path>', OVERRIDE_DATA_PATH, READ_ONLY);
USE datalake;
```
> `OVERRIDE_DATA_PATH` lets DBeaver locate Parquet files using the `<data_dir_path>` instead of the `/opt/data` path recorded by Docker.

### 3. Connect & Explore
Save the settings, connect, and press `F5` to refresh. Both **`metadata`** (internal `ducklake_*` tables) and **`datalake`** (`main_silver`, `main_gold` schemas) appear side by side.
> After a new Airflow/dbt run, right-click the connection and choose **Invalidate/Reconnect** to reload the latest snapshots.


## Connecting DuckLake in Apache Superset

This setup lets you register each DuckLake catalog as its own read-only Superset connection. The included `superset_config.py` automatically enforces `read_only` (via `DB_CONNECTION_MUTATOR`), loads the `ducklake` extension, and attaches the `datalake` catalog for any DuckDB URI ending in `.ducklake`—no extra **Engine Parameters** are required in the UI.

1. In Superset, go to **Settings → Database Connections → + Database** and select **DuckDB**.
2. Enter the **SQLAlchemy URI** for an absolute path inside the container:
   ```uri
   duckdb:////<metadata.ducklake_path>
   ```
3. Click **Test Connection**, then **Connect**.
4. Open **SQL → SQL Lab** and select the database. Both the metadata catalog and `datalake` (`main_silver`, `main_gold` schemas) will be accessible.


## Project Structure
```text
├── airflow/
│   └── dags/
│       ├── tasks/
│       │   ├── bronze.py
│       │   ├── gold.py
│       │   └── silver.py
│       ├── bronze_duckdb_catalog.py
│       ├── datalake_ingest_and_transform.py
│       └── simulate_source_activity.py
├── dbt/
│   ├── models/
│   │   ├── bronze/
│   │   ├── silver/
│   │   └── gold/
│   ├── dbt_project.yml
│   └── profiles.yml
├── postgres/
│   └── init.sql
├── superset/
│   ├── Dockerfile
│   └── superset_config.py
├── .env
├── Dockerfile
├── docker-compose.yaml
├── pyproject.toml
├── uv.lock
└── README.md
```
