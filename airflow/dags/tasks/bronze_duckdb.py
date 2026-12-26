import logging
import pathlib

import duckdb
from airflow.sdk import task
from airflow.sdk.bases.hook import BaseHook

logger = logging.getLogger(__name__)


@task(task_display_name="bronze_duckdb")
def bronze_ingestion():
    pg_uri = BaseHook.get_connection("postgres_source").get_uri()

    with duckdb.connect() as conn:
        conn.execute(f"ATTACH '{pg_uri}' AS pg_src (TYPE POSTGRES, READ_ONLY);")

        # RETRIEVE ALL TABLES
        table_names = [
            row[0]
            for row in conn.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE
                    table_catalog = 'pg_src'
                    AND table_schema = 'public'
                    AND table_type = 'BASE TABLE'
                ORDER BY table_name;
                """
            ).fetchall()
        ]
        logger.info(f"Tables found: {table_names}")

        # Create bronze directory
        bronze_dir = pathlib.Path("/opt/airflow/data/bronze")
        bronze_dir.mkdir(parents=True, exist_ok=True)

        for table_name in table_names:
            # INGEST TABLE ROWS
            safe_table = table_name.replace('"', '""')
            conn.execute(
                f'''
                COPY (
                    SELECT *
                    FROM pg_src.public."{safe_table}"
                ) TO '{bronze_dir}/{table_name}.parquet'
                (FORMAT PARQUET, COMPRESSION ZSTD)
                '''
            )

            (row_count,) = conn.fetchone()
            logger.info(f"{table_name} : {row_count} lines extracted.")
