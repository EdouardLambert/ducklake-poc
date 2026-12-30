from sqlalchemy import event
from sqlalchemy.engine import Engine


def DB_CONNECTION_MUTATOR(uri, params, effective_username, security_manager, source):
    if uri.drivername == "duckdb" and (uri.database or "").endswith(".ducklake"):
        params = dict(params) if params else {}
        connect_args = dict(params.get("connect_args") or {})
        connect_args["read_only"] = True
        params["connect_args"] = connect_args
    return uri, params


@event.listens_for(Engine, "connect")
def attach_ducklake(dbapi_connection, connection_record):
    if not type(dbapi_connection).__module__.startswith("duckdb"):
        return

    cursor = dbapi_connection.cursor()
    try:
        cursor.execute(
            "SELECT path "
            "FROM duckdb_databases() "
            "WHERE path LIKE '%metadata.ducklake' AND type = 'duckdb' LIMIT 1;"
        )
        row = cursor.fetchone()
        if not row:
            return

        escaped_path = row[0].replace("'", "''")
        try:
            cursor.execute("LOAD ducklake;")
        except Exception:
            cursor.execute("INSTALL ducklake; LOAD ducklake;")
        cursor.execute(
            f"ATTACH IF NOT EXISTS 'ducklake:{escaped_path}' AS datalake (READ_ONLY);"
        )

        cursor.execute("USE datalake;")
    finally:
        cursor.close()
