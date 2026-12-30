import datetime

from airflow.sdk import Param, dag
from tasks.bronze import bronze_ingestion
from tasks.gold import gold_transform
from tasks.silver import silver_cleaning
from tasks.update_watermark import commit_watermark


@dag(
    dag_id="datalake_ingest_and_transform",
    start_date=datetime.datetime(2026, 1, 1),
    schedule="@daily",
    max_active_runs=1,
    max_active_tasks=3,
    tags=["datalake"],
    params={
        "full_refresh": Param(
            False,
            type="boolean",
            title="Full Refresh",
            description="Full refresh incremental tables.",
        )
    },
)
def datalake_ingest_and_transform():

    bronze = bronze_ingestion()
    silver = silver_cleaning()
    update_watermark = commit_watermark(bronze)
    gold = gold_transform()

    bronze >> silver >> [update_watermark, gold]


datalake_ingest_and_transform()
