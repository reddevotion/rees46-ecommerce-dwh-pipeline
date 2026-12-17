from __future__ import annotations

import logging
import os
import pathlib
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG, Asset, task

DBT_BIN = os.environ.get("DBT_VENV_PATH", "/opt/airflow/dbt_venv") + "/bin/dbt"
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
    default_args={
        "depends_on_past": True,
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["ecommerce", "staging", "dbt", "clickhouse"],
) as dag:

    @task(task_id="download_dataset")
    def download_dataset(**context) -> str:
        file_name = f"{context['data_interval_start'].strftime('%Y-%b')}.csv.gz"
        dest_path = pathlib.Path(DATASETS_DIR) / file_name
        tmp_path = dest_path.with_suffix(".gz.part")

        if dest_path.exists() and dest_path.stat().st_size > 0:
            size_mb = dest_path.stat().st_size / (1024 * 1024)
            logger.info("File %s already exists (%.1f MB), skipping download.", file_name, size_mb)
            return file_name

        dest_path.parent.mkdir(parents=True, exist_ok=True)
        download_url = f"{BASE_DATASET_URL}/{file_name}"
        logger.info("Starting download: %s -> %s", download_url, dest_path)

        req = urllib.request.Request(download_url, headers={"User-Agent": "Mozilla/5.0"})
        chunk_size = 1024 * 1024
        log_interval = 100 * 1024 * 1024
        downloaded = 0
        next_log = log_interval
        start_time = time.time()

        with urllib.request.urlopen(req, timeout=3600) as resp, open(tmp_path, "wb") as out_file:
            total_size = int(resp.headers.get("Content-Length", 0))
            if total_size:
                logger.info("Total file size: %.1f MB", total_size / (1024 * 1024))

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
                            "Downloaded %.0f / %.0f MB (%.1f%%) — %.1f MB/s",
                            downloaded / (1024 * 1024),
                            total_size / (1024 * 1024),
                            pct,
                            speed_mb,
                        )
                    else:
                        logger.info("Downloaded %.0f MB — %.1f MB/s", downloaded / (1024 * 1024), speed_mb)
                    next_log += log_interval

        tmp_path.replace(dest_path)
        total_time = time.time() - start_time
        final_mb = dest_path.stat().st_size / (1024 * 1024)
        logger.info("Finished downloading %s (%.1f MB) in %.1fs", file_name, final_mb, total_time)
        return file_name

    @task(task_id="ingest_raw_events")
    def ingest_raw_events(file_pattern: str, **context) -> None:
        host = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
        port = os.environ.get("CLICKHOUSE_PORT", "8123")
        url = f"http://{host}:{port}/"
        headers = {
            "X-ClickHouse-User": os.environ["CLICKHOUSE_USER"],
            "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"],
        }
        target_yyyymm = context["data_interval_start"].strftime("%Y%m")

        for fname in ["01_init_databases.sql", "02_create_raw_tables.sql", "03_load_raw_events.sql"]:
            sql_text = (
                (pathlib.Path(SQL_DIR) / fname)
                .read_text(encoding="utf-8")
                .replace("{{ file_pattern }}", file_pattern)
                .replace("{{ target_yyyymm }}", target_yyyymm)
            )
            stmts = [
                s.strip()
                for s in sql_text.split(";")
                if any(not line.strip().startswith("--") for line in s.splitlines() if line.strip())
            ]
            for stmt in stmts:
                req = urllib.request.Request(
                    url,
                    data=stmt.encode("utf-8"),
                    headers=headers,
                    method="POST",
                )
                try:
                    with urllib.request.urlopen(req, timeout=1800) as resp:
                        summary = resp.headers.get("X-ClickHouse-Summary", "")
                        logger.info("%s (%s): HTTP %s %s", fname, file_pattern, resp.status, summary)
                except urllib.error.HTTPError as exc:
                    err_body = exc.read().decode("utf-8", errors="replace")
                    raise RuntimeError(f"ClickHouse error in {fname}: HTTP {exc.code} - {err_body}") from exc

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

    downloaded_file = download_dataset()
    ingest_raw_events(downloaded_file) >> dbt_staging >> check_ready_for_marts >> emit_staging_asset
