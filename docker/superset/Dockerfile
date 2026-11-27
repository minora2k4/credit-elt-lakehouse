FROM apache/superset:6.1.0-py312

# Image lean không kèm driver: psycopg2 (metadata Postgres), duckdb-engine (đọc gold). duckdb phải cùng phiên bản với warehouse
USER root
RUN . /app/.venv/bin/activate && \
    uv pip install --no-cache \
        psycopg2-binary==2.9.13 \
        duckdb==1.5.6 \
        duckdb-engine==0.17.0
USER superset
