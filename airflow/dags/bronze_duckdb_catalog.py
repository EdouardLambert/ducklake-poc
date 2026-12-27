from airflow.sdk import dag
from tasks.bronze import create_bronze_catalog


@dag(
    dag_id="bronze_duckdb_catalog",
    tags=["catalog"],
)
def bronze_duckdb_catalog():

    create_bronze_catalog()


bronze_duckdb_catalog()
