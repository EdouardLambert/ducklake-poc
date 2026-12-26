from airflow.sdk import task

@task
def gold_transform():
    print("GOLD")