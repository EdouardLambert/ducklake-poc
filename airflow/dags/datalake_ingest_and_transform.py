import datetime

from airflow.sdk import dag
from tasks.bronze_duckdb import bronze_ingestion as bronze_ingestion_duckdb
from tasks.bronze_psycopg import bronze_ingestion as bronze_ingestion_psycopg
from tasks.gold import gold_transform
from tasks.silver import silver_cleaning


@dag(start_date=datetime.datetime(2026, 1, 1), schedule="@daily")
def datalake_ingest_and_transform():

    duckdb_bronze = bronze_ingestion_duckdb()
    psycopg_bronze = bronze_ingestion_psycopg()
    silver = silver_cleaning()
    gold = gold_transform()

    [duckdb_bronze, psycopg_bronze] >> silver >> gold


datalake_ingest_and_transform()
