import datetime

from airflow.sdk import dag
from airflow.providers.standard.operators.empty import EmptyOperator


@dag(start_date=datetime.datetime(2026, 1, 1), schedule="@daily")
def test_dag():
    EmptyOperator(task_id="task")


test_dag()