# E-Commerce Funnel, Cohort Retention & LTV DWH (ClickHouse + dbt + Airflow 3 + Superset)

🌐 **Language:** **English** | [Русский](README_RU.md)

### Overview

An end-to-end data engineering and analytics project built on **411M+ REES46 events** (October 2019 — April 2020). The pipeline builds data mart layers in **ClickHouse** for funnel analysis, cohort retention, cumulative LTV, and cross-category migration. Monthly ingestion and incremental staging are orchestrated in **Apache Airflow 3**, trigger downstream **dbt** mart builds via an **Asset** (`clickhouse://core/events`) and **Astronomer Cosmos** (separate `run` and `test` tasks per model), and automatically refresh **Apache Superset** metadata and cache.

- **Data scale:** **411M+** raw events (`2019-Oct` — `2020-Apr`) | **6,697,485** purchase events (≈ **5.45M** unique purchase sessions) | **$2.01B** total GMV
- **BI layer:** interactive 3-tab **Apache Superset** dashboard with automatic startup import and configured Native Filters (`Price Tier`, `Category (Funnel & Cross-Sell)`, `Date Range`)

### Key Findings

1. **Overall Funnel & Retention:** Across the 7-month window, overall funnel conversion reaches **1.74%** (`385M` views in the funnel mart) and average Month-1 buyer retention sits at **19.67%**.
2. **Cohort Conversion Dynamics:** The October 2019 cohort posted the strongest Month-1 retention (**26.30%**), while later cohorts (December 2019 – March 2020) stabilized between **15.13%** and **18.36%**.
3. **Price Tier & Category LTV:** First-purchase `construction` buyers (`622k` buyers) generated **\$472M** in revenue at **\$758.74** LTV, and `electronics` buyers (`471k` buyers) generated **\$363M** at **\$770.28** LTV.
4. **Month-1 Cross-Sell Flows:** Filtering out repeat purchases inside the same category highlights strong cross-category shifts, including **30,914** users moving from `electronics` to `construction` (**41.8%** of electronics cross-sell transitions), led at the subcategory level by `smartphone -> tools` (`21.1k` users).

### Architecture & Asset-Driven Flow

```text
[Monthly REES46 archives: 2019-Oct.csv.gz .. 2020-Apr.csv.gz]
  │
  ▼  DAG 1: ecommerce_staging_monthly (@monthly, catchup=True, max_active_runs=1, depends_on_past=True)
  ├── download_dataset (1 MB chunked download into datasets/)
  ├── ingest_raw_events (ClickHouse HTTP :8123, credentials from env -> SQL scripts 01..03)
  ├── dbt_build_staging (BashOperator: dbt build --select staging, month target_yyyymm)
  ├── check_ready_for_marts (ShortCircuitOperator >= 2020-04)
  └── emit_staging_asset ──▶ Asset("clickhouse://core/events")
                                │
                                ▼  DAG 2: ecommerce_marts_build (Astronomer Cosmos)
                                ├── dbt_dq_gate_tests (reconciles raw = quarantine + core + duplicates)
                                ├── dbt_build_downstream (DbtTaskGroup: run + test tasks per model)
                                │     int_category_thresholds, int_user_profiles (+ integrity test),
                                │     mart_funnel_daily, mart_purchase_cohorts,
                                │     mart_visitor_cohorts, mart_category_migration
                                └── refresh_superset_cache
                                      ├── PUT /api/v1/dataset/{id}/refresh (schema sync)
                                      └── POST /api/v1/cachekey/invalidate (cache invalidation)
                                            │
                                            ▼
                                [Apache Superset: 3-tab dashboard]
```

### Dashboard Previews

#### Tab 1: Acquisition & Seasonality
![Acquisition & Seasonality](images/tab1_acquisition.jpg)

#### Tab 2: LTV & Price Segments
![LTV & Price Segments](images/tab2_ltv.jpg)

#### Tab 3: Cross-Sell & Funnel
![Cross-Sell & Funnel](images/tab3_cross_sell.jpg)

### dbt Docs & Lineage Previews

#### Project View
![dbt Docs Project View](images/dbt_docs_project_view.png)

#### Lineage Graph
![dbt Docs Lineage Graph](images/dbt_docs_lineage_graph.png)

#### Database View
![dbt Docs Database View](images/dbt_docs_db_view.png)

### Engineering Highlights & Design Trade-offs

Because this is a local portfolio project rather than production infrastructure, some choices are intentionally simplified:

1. **Cosmos for marts, `BashOperator` for staging:** The marts DAG uses **Astronomer Cosmos** (`DbtTaskGroup`, `DbtTestLocalOperator`, rendered from a pre-compiled `manifest.json`): each model and its tests run as separate Airflow tasks with their own status, logs, and retries, and a failed test blocks downstream models. The monthly staging DAG keeps a single `dbt build --select staging` command: it runs once a month with the `target_yyyymm` variable under `catchup=True`, `depends_on_past=True`, and `max_active_runs=1`, so per-model tasks would add scheduler overhead for almost no benefit.
2. **HTTP API (`urllib.request`, port `:8123`) instead of `clickhouse-connect`:** Raw tasks only submit SQL files (`01`–`03`) for server-side execution, so the standard library is enough. ClickHouse credentials are read from environment variables and passed via `X-ClickHouse-User` / `X-ClickHouse-Key` headers. When loading `.csv.gz` into ClickHouse `26.8`, parallel parsing is disabled (`input_format_parallel_parsing = 0`) to avoid a false `CANNOT_DECOMPRESS` failure on streamed gzip input.
3. **Direct Superset REST API calls (`PUT /refresh` + `POST /cachekey/invalidate`):** These sync columns and invalidate cache without introducing a separate BI-as-code tool. Credentials come from environment variables, and all ports are bound to `127.0.0.1`.
4. **Targeted DQ tests and Sankey prefixes:** Full-table `unique` tests across 411M+ rows are skipped in favor of `not_null`, `accepted_values`, and singular SQL checks. `1st:` / `2nd:` prefixes prevent cycle errors in ECharts Sankey charts.
5. **Data quality, quarantine, and outlier checks:** During staging, every raw row is checked against `get_rejection_reasons()` rules (`invalid_price`, `invalid_user_id`, `invalid_product_id`, `empty_user_session`, `unknown_event_type`). Rejected rows aren't dropped; they are appended to `events_quarantine` with their rejection reasons, while `core.events` is built only from valid rows using `SELECT DISTINCT` to deduplicate. In the raw table, `714,465` of `411,709,736` rows (~0.17%) have a non-positive price; `core.events` has none, with item prices ranging from `$0.13–$2,574.07`. Only `509` of `5.45M` purchasing sessions exceed `$10k` (`194` contain more than `20` items), so no artificial tail clipping is applied.
6. **Purchase granularity (no `order_id`):** Raw REES46 logs have no `order_id`, so a multi-item cart is recorded as multiple `purchase` rows. Row-level metrics (`orders_count`, the `purchases` step in `funnel_daily`) count purchased line items: `6,697,485` purchase events versus `5,449,934` unique purchasing sessions (`(user_id, user_session)`), or roughly 22.9% higher. Total GMV, cumulative LTV, `active_buyers`, retention, and category migration are unaffected (`uniqExact(user_id)` / `DISTINCT`). For the same reason, GMV divided by purchase events (`$300.21`) reflects average item price; per purchasing session, it comes out to about `$368.8`.
7. **Pipeline reconciliation test:** `assert_pipeline_dq_thresholds.sql` checks the balance `raw = quarantine + core + duplicates` and fails the dbt build if `raw` or `core` is empty, quarantine exceeds 0.5% of raw rows, or the duplicate count is negative or above 0.5%.
8. **Pre-build quality gates:** In the marts DAG, `dbt_dq_gate_tests` runs before any model. Checks on `int_user_profiles` run inside that model's own `test` task, so downstream marts wait for them and don't rebuild on bad data. Dataset-wide tests are excluded from the monthly staging build because they only make sense once all months are loaded.
9. **Multi-service Docker Compose and `.env.example`:** The previous `airflow standalone` setup is replaced with separate `airflow-init`, `airflow-api-server`, `airflow-scheduler`, and `airflow-dag-processor` services (`LocalExecutor`) using health checks and `depends_on` conditions. All credentials and keys (ClickHouse, Postgres, Airflow Fernet and JWT/API keys, Superset) are read from `.env`, while the repo only commits an `.env.example` template with local defaults and placeholders. ClickHouse and Postgres images are pinned by digest, code is mounted with `:ro,z`, and published ports are bound to `127.0.0.1`.
10. **Custom Airflow image with an isolated dbt environment:** The `Dockerfile` extends `apache/airflow`, installs Astronomer Cosmos, and creates a separate virtual environment (`dbt_venv`) for `dbt-core` and `dbt-clickhouse` so dbt dependencies don't conflict with Airflow. Cosmos invokes the binary inside `dbt_venv` via `ExecutionMode.LOCAL` and `dbt_executable_path` (avoiding temporary venv creation per task), `target/` and `logs/` artifacts are routed to a shared `airflow-logs-volume`, versions are parameterized via `ARG`, and the mounted `plugins/` folder supports shared utilities.
11. **Reproducible initialization:** Two scripts run on first startup: Postgres initialization (creates separate metadata databases and users for Airflow and Superset) and `superset_init.sh` (configures Superset, creates the `dm` database if needed, injects `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` from the environment into the connection YAML while packaging the archive with a fixed `1980-01-01` timestamp for Windows bind-mount compatibility, and imports the dashboard from `superset/dashboard_export/`).
### Repository Structure

```text
rees46-ecommerce-dwh-pipeline/
├── dags/
│   ├── ecommerce_staging_monthly.py  # Monthly download, ClickHouse load, staging dbt & Asset emit
│   └── ecommerce_marts_build.py      # Asset-triggered Cosmos marts build, DQ checks & Superset API sync
├── dbt_cohort/
│   ├── macros/                       # DQ rules, schema naming, incremental & category macros
│   ├── models/                       # staging/, intermediate/, marts/, sources.yml
│   ├── tests/                        # assert_core_data_integrity.sql, assert_int_user_profiles_integrity.sql, assert_pipeline_dq_thresholds.sql
│   ├── dbt_project.yml
│   └── profiles.yml
├── plugins/                          # Shared Airflow utilities (mounted read-only)
├── scripts/
│   ├── postgres-init/                # Creates metadata databases and users for Airflow and Superset
│   └── superset_init.sh              # Superset setup and dashboard import
├── images/
├── sql/                              # ClickHouse DDL, raw ingestion (01..03) & reference scripts
├── superset/
│   └── dashboard_export/             # Exported Superset YAML metadata
├── .env.example
├── docker-compose.yaml               # ClickHouse, Postgres, Airflow 3 & Superset stack
├── Dockerfile
├── Dockerfile.superset
├── superset_config.py
├── README.md
└── README_RU.md
```

### How to Run Locally

1. **Copy `.env.example` to `.env`:**
   ```bash
   cp .env.example .env
   ```
   Default values in `.env.example`:
   ```env
   ## Postgres configuration
   POSTGRES_DB=pg-metadata
   POSTGRES_USER=pguser
   POSTGRES_PASSWORD=pguser
   
   ## Superset configuration
   SUPERSET_USER=admin
   SUPERSET_PASSWORD=admin
   SUPERSET_DB_NAME=superset
   SUPERSET_DB_USER=superset
   SUPERSET_DB_PASSWORD=superset
   SUPERSET_SECRET_KEY=change_me_superset_secret
   
   ## ClickHouse configuration
   CLICKHOUSE_USER=analytics
   CLICKHOUSE_PASSWORD=clickhouse
   
   ## Airflow configuration
   AIRFLOW_UID=50000
   AIRFLOW_DB_NAME=airflow
   AIRFLOW_DB_USER=airflow
   AIRFLOW_DB_PASSWORD=airflow
   AIRFLOW_FERNET_KEY=change_me_32_byte_url_safe_base64_key
   AIRFLOW_API_SECRET_KEY=change_me_random_secret_key
   AIRFLOW_ADMIN_PASSWORD=admin

   ```
   Keys are generated locally:
   ```bash
   python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```
   Optional variables: `AIRFLOW_UID`, `AIRFLOW_PORT`, `SUPERSET_PORT`, `CLICKHOUSE_HTTP_PORT`, `CLICKHOUSE_TCP_PORT`.
2. **Build and start the stack** (the first build installs Astronomer Cosmos and the isolated dbt virtualenv):
   ```bash
   docker compose up -d --build
   ```
   `airflow-init` runs metadata database migrations and parses the dbt project, while `superset-init` configures Superset and imports the dashboard before the web services start.
3. **Run ingestion and staging in Airflow (`http://127.0.0.1:8080`):** sign in as `admin` using `AIRFLOW_ADMIN_PASSWORD`. DAGs start paused by default, so unpause both `ecommerce_staging_monthly` and `ecommerce_marts_build`. The staging DAG downloads and loads monthly files from `2019-Oct` through `2020-Apr`. Once `2020-04` completes, `emit_staging_asset` publishes `clickhouse://core/events` and triggers `ecommerce_marts_build`.
4. **Open Superset (http://127.0.0.1:8088):** sign in with `SUPERSET_USER` / `SUPERSET_PASSWORD`. `superset-init` imports the dashboard automatically; if import fails on an empty metadata volume, zip the contents of `superset/dashboard_export/` and upload it via Dashboards -> Import.
5. **Optional manual dbt run:**
   ```bash
   docker compose --profile dbt-cli run --rm dbt build --select staging
   ```
