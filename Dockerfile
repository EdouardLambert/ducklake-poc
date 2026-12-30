FROM apache/airflow:latest-python3.12

# Copy the uv binary from the official image
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

COPY --chown=airflow:0 pyproject.toml uv.lock /tmp/

# Export locked dependencies and install them into Airflow's Python environment
RUN uv export --frozen --no-dev --no-emit-project --no-hashes --project /tmp -o /tmp/requirements.txt \
    && pip install --no-cache-dir --prefer-binary -r /tmp/requirements.txt \
    && rm -f /tmp/pyproject.toml /tmp/uv.lock /tmp/requirements.txt

# Pre-install the DuckDB postgres and ducklake extension into /home/airflow/.duckdb
RUN python -c "import duckdb; duckdb.sql('INSTALL postgres; INSTALL ducklake;')"

USER root
RUN mkdir -p /home/airflow/.duckdb && chgrp -R 0 /home/airflow/.duckdb && chmod -R g+rwX /home/airflow/.duckdb
USER airflow