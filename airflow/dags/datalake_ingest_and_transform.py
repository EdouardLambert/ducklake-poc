import datetime

from airflow.sdk import dag
from tasks.bronze import bronze_ingestion_duckdb, bronze_ingestion_psycopg
from tasks.gold import gold_transform
from tasks.silver import silver_cleaning


@dag(
    dag_id="datalake_ingest_and_transform",
    start_date=datetime.datetime(2026, 1, 1),
    schedule="@daily",
    max_active_runs=1,
    max_active_tasks=3,
    tags=["datalake"],
)
def datalake_ingest_and_transform():

    duckdb_bronze = bronze_ingestion_duckdb()
    psycopg_bronze = bronze_ingestion_psycopg()
    silver = silver_cleaning()
    gold = gold_transform()

    [duckdb_bronze, psycopg_bronze] >> silver >> gold


datalake_ingest_and_transform()
