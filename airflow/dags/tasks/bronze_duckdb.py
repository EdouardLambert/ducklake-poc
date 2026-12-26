import logging

import duckdb
from airflow.sdk import task
from airflow.sdk.bases.hook import BaseHook

logger = logging.getLogger(__name__)


@task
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
                ORDER BY table_name;
                """
            ).fetchall()
        ]
        logger.info(f"Tables trouvées : {table_names}")

        for table_name in table_names:
            logger.info(f"=== [{table_name}] ===")

            # RETRIEVE TABLE SCHEMA
            schema_info = [
                conn.execute(
                    """
                    SELECT column_name, data_type, is_nullable
                    FROM information_schema.columns
                    WHERE
                        table_catalog = 'pg_src'
                        AND table_schema = 'public'
                        AND table_name = ?
                    ORDER BY ordinal_position;
                    """,
                    [table_name],
                ).fetchall()
            ]
            logger.info(f"Schéma : {schema_info}")

            # RETRIEVE TABLE ROWS
            safe_table = table_name.replace('"', '""')
            rows = conn.execute(
                f'SELECT * FROM pg_src.public."{safe_table}"'
            ).fetchall()
            logger.info(f"{len(rows)} lignes exraites.")
