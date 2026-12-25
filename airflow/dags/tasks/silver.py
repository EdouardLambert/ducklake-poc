from airflow.sdk import task

@task
def silver_cleaning():
    print("SILVER")