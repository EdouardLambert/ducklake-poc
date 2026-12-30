import logging

from airflow.sdk import get_current_context, task

logger = logging.getLogger(__name__)


@task.bash(task_display_name="silver")
def silver_cleaning():
    context = get_current_context()
    full_refresh = context["params"]["full_refresh"]
    ts_nodash = context["ts_nodash"]
    ingestion_timestamp = "*" if full_refresh else ts_nodash

    logger.info("Mode: %s", "Full refresh" if full_refresh else "Incremental load")
    logger.info("Delta identifier: %s", ingestion_timestamp)

    return (
        "dbt run --project-dir $DBT_PATH "
        "--select silver "
        f'--vars \'{{"ingestion_timestamp": "{ingestion_timestamp}"}}\' '
        f"{'--full-refresh' if full_refresh else ''}"
    )
