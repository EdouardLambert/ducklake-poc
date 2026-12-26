import logging

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import task
from psycopg import sql

logger = logging.getLogger(__name__)


@task
def bronze_ingestion():
    pg_hook = PostgresHook(postgres_conn_id="postgres_source")

    with pg_hook.get_conn() as conn, conn.cursor() as cursor:
        # RETRIEVE ALL TABLES
        cursor.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'public'
            ORDER BY table_name;
            """
        )
        table_names = [row[0] for row in cursor.fetchall()]
        logger.info(f"Tables trouvées : {table_names}")

        for table_name in table_names:
            logger.info(f"=== [{table_name}] ===")

            # RETRIEVE TABLE SCHEMA
            cursor.execute(
                """
                SELECT column_name, data_type, is_nullable
                FROM information_schema.columns
                WHERE
                    table_schema = 'public'
                    AND table_name = %s
                ORDER BY ordinal_position;
                """,
                (table_name,),
            )
            schema_info = cursor.fetchall()
            logger.info(f"Schéma : {schema_info}")

            # RETRIEVE TABLE ROWS
            cursor.execute(
                sql.SQL("SELECT * FROM {}").format(sql.Identifier(table_name))
            )
            rows = cursor.fetchall()
            logger.info(f"{len(rows)} lignes exraites.")
