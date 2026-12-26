import logging
import pathlib

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import task
from airflow.sdk.bases.hook import BaseHook
from psycopg import sql

logger = logging.getLogger(__name__)


@task(task_display_name="bronze_duckdb")
def bronze_ingestion_duckdb(ts_nodash: str):
    logger.info(f"Delta identifier: {ts_nodash}")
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
        bronze_dir = pathlib.Path("/opt/airflow/data/bronze_duckdb")
        bronze_dir.mkdir(parents=True, exist_ok=True)

        for table_name in table_names:
            # INGEST TABLE ROWS
            safe_table = table_name.replace('"', '""')
            output_path = f"{bronze_dir}/{safe_table}.parquet"

            conn.execute(
                f"""
                COPY (
                    SELECT *
                    FROM pg_src.public."{safe_table}"
                ) TO '{output_path}'
                (FORMAT PARQUET, COMPRESSION ZSTD)
                """
            )

            res = conn.execute(
                f"""
                SELECT COALESCE(SUM(num_rows), 0)
                FROM parquet_file_metadata('{output_path}')
                """
            ).fetchone()

            row_count = res[0] if res is not None else 0
            logger.info(f"{table_name} : {row_count} lines extracted.")


@task(task_display_name="bronze_psycopg")
def bronze_ingestion_psycopg():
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


@task
def create_bronze_catalog():
    # Create bronze directory
    bronze_dir = pathlib.Path("/opt/airflow/data/bronze_duckdb")
    bronze_dir.mkdir(parents=True, exist_ok=True)

    bronze_cat = bronze_dir / "bronze_catalog.duckdb"

    with duckdb.connect(bronze_cat) as conn:
        for file_path in bronze_dir.glob(pattern="*.parquet"):
            safe_table = file_path.stem.replace('"', '""')

            conn.execute(
                f"""
                CREATE OR REPLACE TABLE {safe_table} AS (
                    SELECT *
                    FROM read_parquet(?)
                );
                """,
                [str(file_path)],
            )
