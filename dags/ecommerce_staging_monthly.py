from datetime import datetime
from airflow.sdk import DAG, Asset, task
import os
import pathlib
import shutil
import logging
import time
import urllib.error
import urllib.request
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator

DBT_BIN = "/opt/airflow/dbt_venv/bin/dbt"
DBT_PROJECT_DIR = "/opt/airflow/dbt_cohort"
DBT_PROFILES_DIR = "/opt/airflow/dbt_cohort"
SQL_DIR = "/opt/airflow/sql"
DATASETS_DIR = "/opt/airflow/datasets"
BASE_DATASET_URL = "https://data.rees46.com/datasets/marketplace"

STAGING_EVENTS_ASSET = Asset("clickhouse://core/events")

logger = logging.getLogger("airflow.task")

with DAG(
    dag_id="ecommerce_staging_monthly",
    start_date=datetime(2019, 10, 1),
    end_date=datetime(2020, 4, 30),
    schedule="@monthly",
    catchup=True,
    max_active_runs=1,
    default_args={"depends_on_past": True},
    tags=["ecommerce", "staging", "dbt"],
) as dag:

    @task(task_id="download_dataset")
    def download_dataset(**context):
        file_name = f"{context['data_interval_start'].strftime('%Y-%b')}.csv.gz"
        dest_path = pathlib.Path(DATASETS_DIR) / file_name
        tmp_path = dest_path.with_suffix(".gz.part")

        if dest_path.exists() and dest_path.stat().st_size > 0:
            size_mb = dest_path.stat().st_size / (1024 * 1024)
            logger.info(f"File {file_name} already exists ({size_mb:.1f} MB), skipping download.")
            return file_name

        dest_path.parent.mkdir(parents=True, exist_ok=True)
        download_url = f"{BASE_DATASET_URL}/{file_name}"
        logger.info(f"Starting download: {download_url} -> {dest_path}")

        req = urllib.request.Request(download_url, headers={"User-Agent": "Mozilla/5.0"})
        chunk_size = 1024 * 1024  # 1 MB
        log_interval = 100 * 1024 * 1024  # Log every 100 MB
        downloaded = 0
        next_log = log_interval
        start_time = time.time()

        with urllib.request.urlopen(req, timeout=3600) as resp, open(tmp_path, "wb") as out_file:
            total_size = int(resp.headers.get("Content-Length", 0))
            if total_size:
                logger.info(f"Total file size: {total_size / (1024 * 1024):.1f} MB")

            while True:
                chunk = resp.read(chunk_size)
                if not chunk:
                    break
                out_file.write(chunk)
                downloaded += len(chunk)

                if downloaded >= next_log:
                    elapsed = max(time.time() - start_time, 0.001)
                    speed_mb = (downloaded / (1024 * 1024)) / elapsed
                    if total_size:
                        pct = (downloaded / total_size) * 100
                        logger.info(
                            f"Downloaded {downloaded / (1024 * 1024):.0f} / "
                            f"{total_size / (1024 * 1024):.0f} MB ({pct:.1f}%) — {speed_mb:.1f} MB/s"
                        )
                    else:
                        logger.info(f"Downloaded {downloaded / (1024 * 1024):.0f} MB — {speed_mb:.1f} MB/s")
                    next_log += log_interval

        tmp_path.replace(dest_path)
        total_time = time.time() - start_time
        final_mb = dest_path.stat().st_size / (1024 * 1024)
        logger.info(f"Finished downloading {file_name} ({final_mb:.1f} MB) in {total_time:.1f}s")
        return file_name


    @task(task_id="ingest_raw_events")
    def ingest_raw_events(file_pattern: str):
        url = f"http://{os.getenv('CLICKHOUSE_HOST', 'clickhouse')}:8123/?user=default"
        for fname in ["01_init_databases.sql", "02_create_raw_tables.sql", "03_load_raw_events.sql"]:
            sql_text = (pathlib.Path(SQL_DIR) / fname).read_text(encoding="utf-8").replace("{{ file_pattern }}",
                                                                                           file_pattern)
            stmts = [s.strip() for s in sql_text.split(";") if
                     any(not l.strip().startswith("--") for l in s.splitlines() if l.strip())]
            for stmt in stmts:
                req = urllib.request.Request(url, data=stmt.encode("utf-8"), method="POST")
                try:
                    with urllib.request.urlopen(req, timeout=1800) as resp:
                        print(f"{fname} ({file_pattern}): HTTP {resp.status}")
                except urllib.error.HTTPError as e:
                    err_body = e.read().decode("utf-8", errors="replace")
                    raise RuntimeError(f"ClickHouse error in {fname}: HTTP {e.code} - {err_body}") from e


    dbt_staging = BashOperator(
        task_id="dbt_build_staging",
        bash_command=f"""
           {DBT_BIN} build \
             --select staging \
             --exclude assert_pipeline_dq_thresholds assert_core_data_integrity \
             --project-dir {DBT_PROJECT_DIR} \
             --profiles-dir {DBT_PROFILES_DIR} \
             --vars '{{"target_yyyymm": {{{{ data_interval_start.strftime("%Y%m") }}}}}}'
           """,
    )


    check_ready_for_marts = ShortCircuitOperator(
        task_id="check_ready_for_marts",
        python_callable=lambda **ctx: ctx["data_interval_start"].strftime("%Y-%m") >= "2020-04",
    )

    emit_staging_asset = BashOperator(
        task_id="emit_staging_asset",
        outlets=[STAGING_EVENTS_ASSET],
        bash_command="echo 'All staging partitions ready — triggering downstream marts DAG'",
    )

    file_name = download_dataset()

    ingest_raw_events(file_name) >> dbt_staging >> check_ready_for_marts >> emit_staging_asset

