from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from airflow.sdk import Asset, dag, task
from cosmos import DbtTaskGroup, ExecutionConfig, ProjectConfig, RenderConfig, ProfileConfig
from cosmos.operators.local import DbtTestLocalOperator
from cosmos.constants import ExecutionMode, LoadMode

CORE_EVENTS_ASSET = Asset("clickhouse://core/events")

DBT_PROJECT_DIR = Path("/opt/airflow/dbt_cohort")
DBT_TARGET_DIR = Path(os.environ.get("DBT_TARGET_PATH", "/opt/airflow/logs/dbt/target"))
DBT_MANIFEST_PATH = DBT_TARGET_DIR / "manifest.json"
DBT_EXECUTABLE = os.environ.get("DBT_VENV_PATH", "/opt/airflow/dbt_venv") + "/bin/dbt"

profile_cfg = ProfileConfig(
    profile_name="dbt_cohort",
    target_name="dev",
    profiles_yml_filepath=DBT_PROJECT_DIR / "profiles.yml",
)

dbt_env = {
    "DBT_PROFILES_DIR": str(DBT_PROJECT_DIR),
    "DBT_TARGET_PATH": str(DBT_TARGET_DIR),
    "DBT_LOG_PATH": os.environ.get("DBT_LOG_PATH", "/opt/airflow/logs/dbt/logs"),
}


def _superset_request(
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    token: str | None = None,
) -> dict[str, Any]:
    base_url = os.environ["SUPERSET_URL"].rstrip("/")
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"

    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = Request(f"{base_url}{path}", data=data, headers=headers, method=method)

    try:
        with urlopen(req, timeout=30) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except (HTTPError, URLError) as exc:
        raise RuntimeError(f"Superset API {method} {path} failed: {exc}") from exc


@dag(
    dag_id="ecommerce_marts_build",
    schedule=[CORE_EVENTS_ASSET],
    start_date=datetime(2020, 4, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["ecommerce", "dbt", "cosmos", "clickhouse", "superset"],
)
def ecommerce_marts_build() -> None:
    dq_gate_tests = DbtTestLocalOperator(
        task_id="dbt_dq_gate_tests",
        project_dir=DBT_PROJECT_DIR,
        profile_config=profile_cfg,
        dbt_executable_path=DBT_EXECUTABLE,
        select=["assert_pipeline_dq_thresholds"],
        install_deps=False,
        append_env=True,
        env=dbt_env,
    )


    dbt_marts = DbtTaskGroup(
        group_id="dbt_build_downstream",
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT_DIR,
            manifest_path=DBT_MANIFEST_PATH,
        ),
        profile_config=ProfileConfig(
            profile_name="dbt_cohort",
            target_name="dev",
            profiles_yml_filepath=DBT_PROJECT_DIR / "profiles.yml",
        ),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.LOCAL,
            dbt_executable_path=DBT_EXECUTABLE,
        ),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            exclude=["path:models/staging"],
        ),
        operator_args={
            "install_deps": False,
            "append_env": True,
            "env": {
                "DBT_PROFILES_DIR": str(DBT_PROJECT_DIR),
                "DBT_TARGET_PATH": str(DBT_TARGET_DIR),
                "DBT_LOG_PATH": os.environ.get("DBT_LOG_PATH", "/opt/airflow/logs/dbt/logs"),
            },
        },
    )

    @task(retries=2, retry_delay=timedelta(seconds=30))
    def refresh_superset_cache() -> None:
        login = _superset_request(
            "POST",
            "/api/v1/security/login",
            payload={
                "username": os.environ["SUPERSET_USER"],
                "password": os.environ["SUPERSET_PASSWORD"],
                "provider": "db",
                "refresh": True,
            },
        )
        access_token = login["access_token"]

        datasets = _superset_request("GET", "/api/v1/dataset/?q=(page_size:100)", token=access_token)
        dataset_ids = [item["id"] for item in datasets.get("result", [])]

        for dataset_id in dataset_ids:
            _superset_request(
                "PUT",
                f"/api/v1/dataset/{dataset_id}/refresh",
                token=access_token,
            )

        _superset_request(
            "POST",
            "/api/v1/cachekey/invalidate",
            payload={"datasource_uids": []},
            token=access_token,
        )

    dq_gate_tests >> dbt_marts >> refresh_superset_cache()


ecommerce_marts_build()
