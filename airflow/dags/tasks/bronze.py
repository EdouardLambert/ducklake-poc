from airflow.sdk import task

@task
def bronze_ingestion():
    print("BRONZE")