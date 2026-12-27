import json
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


def get_max_updated_at(watermark_path: pathlib.Path) -> str | None:
    try:
        watermark = json.loads(watermark_path.read_text(encoding="utf-8"))
        return watermark.get("max_updated_at") or None
    except FileNotFoundError:
        return None
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        logger.warning(
            f"Corrupted watermark at '{watermark_path}': {e}. Deleting file and falling back to full load."
        )
        watermark_path.unlink(missing_ok=True)
        return None


@task(task_display_name="bronze_duckdb")
def bronze_ingestion_duckdb(ts_nodash: str | None = None) -> str:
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
            safe_table = table_name.replace('"', '""')

            # Create table directory
            table_dir = bronze_dir / table_name
            table_dir.mkdir(parents=True, exist_ok=True)

            output_path = table_dir / f"{table_name}_{ts_nodash}.parquet"
            watermark_path = table_dir / "watermark.json"

            max_updated_at = get_max_updated_at(watermark_path)

            # INGEST TABLE ROWS
            conn.execute(
                f"""
                COPY (
                    SELECT *
                    FROM pg_src.public."{safe_table}"
                    {f"WHERE updated_at > '{max_updated_at}'" if max_updated_at else ""}
                ) TO '{output_path}'
                (FORMAT PARQUET, COMPRESSION ZSTD);
                """
            )

            # Get number of lines extracted
            res = conn.execute(
                """
                SELECT COALESCE(SUM(num_rows), 0)
                FROM parquet_file_metadata(?);
                """,
                [str(output_path)],
            ).fetchone()
            row_count = res[0] if res is not None else 0
            logger.info(f"{table_name} : {row_count} lines extracted.")

            if row_count == 0:
                continue

            # Get new_max_updated_at
            res = conn.execute(
                """
                SELECT MAX("updated_at")
                FROM read_parquet(?);
                """,
                [str(output_path)],
            ).fetchone()
            new_max_updated_at = res[0] if res is not None else None

            if new_max_updated_at is None:
                continue

            with open(watermark_path, "w", encoding="utf-8") as watermark:
                json.dump(
                    {
                        "table": table_name,
                        "max_updated_at": new_max_updated_at,
                    },
                    watermark,
                    indent=4,
                    default=str,
                )

    return ts_nodash


@task(task_display_name="bronze_psycopg")
def bronze_ingestion_psycopg(ts_nodash: str | None = None) -> str:
    logger.info(f"Delta identifier: {ts_nodash}")
    pg_hook = PostgresHook(postgres_conn_id="postgres_source")

    with pg_hook.get_conn() as conn, conn.cursor() as cursor:
        # Retrieve all base tables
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
            # Create table directory
            table_dir = bronze_dir / table_name
            table_dir.mkdir(parents=True, exist_ok=True)

            output_path = table_dir / f"{table_name}_{ts_nodash}.parquet"
            watermark_path = table_dir / "watermark.json"

            max_updated_at = get_max_updated_at(watermark_path)

            # Ingest table rows
            if max_updated_at:
                cursor.execute(
                    sql.SQL("SELECT * FROM {} WHERE updated_at > %s").format(
                        sql.Identifier(table_name)
                    ),
                    (max_updated_at,),
                )
            else:
                cursor.execute(
                    sql.SQL("SELECT * FROM {}").format(sql.Identifier(table_name))
                )

            rows = cursor.fetchall()
            col_names = [desc[0] for desc in cursor.description]

            # Build Arrow table
            if rows:
                columns = list(zip(*rows))
                arrow_table = pa.table(dict(zip(col_names, columns)))
            else:
                columns = []
                arrow_table = pa.table({col: [] for col in col_names})

            pq.write_table(arrow_table, output_path, compression="zstd")

            row_count = len(rows)
            logger.info(f"{table_name} : {row_count} lines extracted.")

            if row_count == 0:
                continue

            # Get new_max_updated_at from the extracted rows
            updated_at_idx = col_names.index("updated_at")
            new_max_updated_at = max(
                (val for val in columns[updated_at_idx] if val is not None),
                default=None,
            )

            if new_max_updated_at is None:
                continue

            with open(watermark_path, "w", encoding="utf-8") as watermark:
                json.dump(
                    {
                        "table": table_name,
                        "max_updated_at": new_max_updated_at,
                    },
                    watermark,
                    indent=4,
                    default=str,
                )

    return ts_nodash


@task
def create_bronze_catalog():
    # Create bronze directory
    bronze_dir = pathlib.Path("/opt/airflow/data/bronze_duckdb")
    bronze_dir.mkdir(parents=True, exist_ok=True)

    bronze_cat = bronze_dir / "bronze_catalog.duckdb"

    with duckdb.connect(bronze_cat) as conn:
        for table_folder_path in bronze_dir.iterdir():
            safe_schema = table_folder_path.stem.replace('"', '""')

            for file_path in table_folder_path.glob(pattern="*.parquet"):
                safe_table = file_path.stem.replace('"', '""')

                conn.execute(
                    f"""
                    CREATE SCHEMA IF NOT EXISTS {safe_schema};
                    CREATE OR REPLACE TABLE {safe_schema}.{safe_table} AS (
                        SELECT *
                        FROM read_parquet(?)
                    );
                    """,
                    [str(file_path)],
                )
