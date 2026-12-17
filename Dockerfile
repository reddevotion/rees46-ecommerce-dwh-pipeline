FROM apache/airflow:3.4.0-python3.12

ARG COSMOS_VERSION=1.16.0
ARG DBT_CORE_VERSION=1.12.8
ARG DBT_CLICKHOUSE_VERSION=1.10.4

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DBT_VENV_PATH=/opt/airflow/dbt_venv

RUN --mount=type=cache,target=/home/airflow/.cache/pip,uid=50000,gid=0 \
    pip install --no-cache-dir \
        "astronomer-cosmos==${COSMOS_VERSION}"

RUN --mount=type=cache,target=/home/airflow/.cache/pip,uid=50000,gid=0 \
    python -m venv "${DBT_VENV_PATH}" \
    && "${DBT_VENV_PATH}/bin/pip" install --upgrade pip \
    && "${DBT_VENV_PATH}/bin/pip" install \
        "dbt-core==${DBT_CORE_VERSION}" \
        "dbt-clickhouse==${DBT_CLICKHOUSE_VERSION}"