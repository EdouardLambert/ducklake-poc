import logging

from airflow.sdk import task

logger = logging.getLogger(__name__)


@task.bash(task_display_name="gold")
def gold_transform():
    return "dbt run --project-dir $DBT_PATH --select gold"
