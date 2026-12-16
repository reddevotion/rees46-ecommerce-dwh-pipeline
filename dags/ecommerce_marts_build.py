from datetime import datetime
from airflow.sdk import DAG, Asset, task
import urllib.request
import json
from airflow.providers.standard.operators.bash import BashOperator

DBT_BIN = "/opt/airflow/dbt_venv/bin/dbt"
DBT_PROJECT_DIR = "/opt/airflow/dbt_cohort"
DBT_PROFILES_DIR = "/opt/airflow/dbt_cohort"

STAGING_EVENTS_ASSET = Asset("clickhouse://core/events")

SUPERSET_URL = "http://superset:8088"
SUPERSET_USER = "admin"
SUPERSET_PASSWORD = "admin"

with DAG(
    dag_id="ecommerce_marts_build",
    start_date=datetime(2019, 10, 1),
    schedule=[STAGING_EVENTS_ASSET],
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "marts", "dbt"],
) as dag:

    dbt_downstream = BashOperator(
        task_id="dbt_build_downstream",
        bash_command=f"""
        {DBT_BIN} build \
          --exclude staging \
          --project-dir {DBT_PROJECT_DIR} \
          --profiles-dir {DBT_PROFILES_DIR}
        """,
    )


    @task
    def refresh_superset_cache():
        login_req = urllib.request.Request(
            f"{SUPERSET_URL}/api/v1/security/login",
            data=json.dumps({
                "username": SUPERSET_USER,
                "password": SUPERSET_PASSWORD,
                "provider": "db",
            }).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(login_req, timeout=30) as resp:
            token = json.loads(resp.read().decode("utf-8"))["access_token"]

        auth_headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
        }

        ds_req = urllib.request.Request(f"{SUPERSET_URL}/api/v1/dataset/", headers=auth_headers)
        with urllib.request.urlopen(ds_req, timeout=30) as resp:
            datasets = json.loads(resp.read().decode("utf-8")).get("result", [])

        dm_datasets = [ds for ds in datasets if ds.get("schema") == "dm"]
        if not dm_datasets:
            print("No 'dm' datasets registered in Superset yet — skipping cache invalidation.")
            return

        for ds in dm_datasets:
            refresh_req = urllib.request.Request(
                f"{SUPERSET_URL}/api/v1/dataset/{ds['id']}/refresh",
                headers=auth_headers,
                method="PUT",
            )
            with urllib.request.urlopen(refresh_req, timeout=30) as resp:
                print(f"Refreshed schema for {ds['table_name']}: HTTP {resp.status}")   

        uids = [f"{ds['id']}__table" for ds in dm_datasets]
        names = [f"{ds['table_name']} ({ds['id']}__table)" for ds in dm_datasets]

        inv_req = urllib.request.Request(
            f"{SUPERSET_URL}/api/v1/cachekey/invalidate",
            data=json.dumps({"datasource_uids": uids}).encode("utf-8"),
            headers=auth_headers,
            method="POST",
        )
        with urllib.request.urlopen(inv_req, timeout=30) as resp:
            print(f"Invalidated cache for {', '.join(names)}: HTTP {resp.status}")

dbt_downstream >> refresh_superset_cache()

