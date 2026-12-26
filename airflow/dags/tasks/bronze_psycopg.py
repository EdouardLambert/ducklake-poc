import logging
import pathlib

import pyarrow as pa
import pyarrow.parquet as pq
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import task
from psycopg import sql

logger = logging.getLogger(__name__)


@task(task_display_name="bronze_psycopg")
def bronze_ingestion():
    pg_hook = PostgresHook(postgres_conn_id="postgres_source")

    with pg_hook.get_conn() as conn, conn.cursor() as cursor:
        # RETRIEVE ALL TABLES
        cursor.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE
                table_schema = 'public'
                AND table_type = 'BASE TABLE'
            ORDER BY table_name;
            """
        )
        table_names = [row[0] for row in cursor.fetchall()]
        logger.info(f"Tables found: {table_names}")

        # Create bronze directory
        bronze_dir = pathlib.Path("/opt/airflow/data/bronze_psycopg")
        bronze_dir.mkdir(parents=True, exist_ok=True)

        for table_name in table_names:
            # INGEST TABLE ROWS
            cursor.execute(
                sql.SQL("SELECT * FROM {}").format(sql.Identifier(table_name))
            )
            rows = cursor.fetchall()
            col_names = [desc[0] for desc in cursor.description]

            # BUILD ARROW TABLE
            if rows:
                columns = list(zip(*rows))
                arrow_table = pa.table(dict(zip(col_names, columns)))
            else:
                arrow_table = pa.table({col: [] for col in col_names})

            output_path = bronze_dir / f"{table_name}.parquet"
            pq.write_table(arrow_table, output_path, compression="zstd")

            logger.info(f"{table_name} : {len(rows)} lines extracted.")
