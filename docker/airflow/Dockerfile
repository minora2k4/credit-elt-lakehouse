ARG AIRFLOW_VERSION
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12
ARG AIRFLOW_VERSION

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt

# dbt ở venv riêng để không xung đột phụ thuộc với Airflow
COPY docker/airflow/requirements-dbt.txt /tmp/requirements-dbt.txt
RUN python -m venv /opt/airflow/dbt_venv \
 && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt

# Hai môi trường cùng phiên bản duckdb nên dùng chung extension
RUN python -c "import duckdb; c = duckdb.connect(); \
[c.execute(s) for s in ('INSTALL httpfs', 'INSTALL delta')]" \
 && chmod -R g+rwX /home/airflow/.duckdb

USER root
RUN mkdir -p /opt/warehouse && chown airflow:0 /opt/warehouse && chmod 2775 /opt/warehouse
USER airflow

ENV DBT_EXECUTABLE=/opt/airflow/dbt_venv/bin/dbt
