FROM apache/airflow:3.4.0-python3.12

RUN python -m venv /opt/airflow/dbt_venv && \
    /opt/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-clickhouse
