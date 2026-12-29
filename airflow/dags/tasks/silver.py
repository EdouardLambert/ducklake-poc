import logging

from airflow.sdk import task

logger = logging.getLogger(__name__)


@task.bash(task_display_name="silver")
def silver_cleaning(ts_nodash: str | None = None):
    logger.info(f"Delta identifier: {ts_nodash}")
    return (
        "dbt run --project-dir $DBT_PATH "
        "--select silver "
        f'--vars \'{{"ingestion_timestamp": "{ts_nodash}"}}\''
    )
