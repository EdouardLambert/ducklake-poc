FROM apache/superset:latest

USER root

# Install DuckDB driver and SQLAlchemy dialect
RUN uv pip install --python /app/.venv/bin/python duckdb duckdb-engine;

# Prepare writable home for SQLite metadata DB and DuckDB extensions
RUN mkdir -p /app/superset_home/.duckdb && \
    chgrp -R 0 /app/superset_home && \
    chmod -R g+rwX /app/superset_home

ENV HOME=/app/superset_home
USER superset