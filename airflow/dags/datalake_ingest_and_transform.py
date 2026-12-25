import datetime

from airflow.sdk import dag

from tasks.bronze import bronze_ingestion
from tasks.silver import silver_cleaning
from tasks.gold import gold_transform


@dag(start_date=datetime.datetime(2026, 1, 1), schedule="@daily")
def datalake_ingest_and_transform():

    bronze = bronze_ingestion()
    silver = silver_cleaning()
    gold = gold_transform()

    bronze >> silver >> gold

datalake_ingest_and_transform()