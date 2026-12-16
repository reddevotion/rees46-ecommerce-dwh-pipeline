# E-Commerce Funnel, Cohort Retention & LTV DWH (ClickHouse + dbt + Airflow 3 + Superset)

🌐 **Language:** **English** | [Русский](README_RU.md)

### Overview

An end-to-end analytics engineering project processing **411M+ REES46 e-commerce events** (October 2019 – April 2020) into layered ClickHouse data marts for funnel conversion, cohort retention, cumulative LTV, and cross-category migration. Monthly ingestion and incremental staging run in **Apache Airflow 3**, triggering downstream **dbt** builds via an Airflow **Asset** (`clickhouse://core/events`) and syncing **Apache Superset** metadata and caches automatically.

- **Dataset Scale:** **411M+** raw events (`2019-Oct` through `2020-Apr`) | **6,697,485** purchase events (≈ **5.45M** unique purchase sessions) | **\$2.01B** total GMV
- **BI Layer:** 3-tab interactive **Apache Superset** dashboard with scoped Native Filters (`Price Tier`, `Category (Funnel & Cross-Sell)`, `Date Range`)

### Key Findings

1. **Overall Funnel & Retention:** Across the 7-month window, overall funnel conversion reaches **1.74%** (`385M` views in the funnel mart) and average Month-1 buyer retention sits at **19.67%**.
2. **Cohort Conversion Dynamics:** The October 2019 cohort posted the strongest Month-1 retention (**26.30%**), while later cohorts (December 2019 – March 2020) stabilized between **15.13%** and **18.36%**.
3. **Price Tier & Category LTV:** First-purchase `construction` buyers (`622k` buyers) generated **\$472M** in revenue at **\$758.74** LTV, and `electronics` buyers (`471k` buyers) generated **\$363M** at **\$770.28** LTV.
4. **Month-1 Cross-Sell Flows:** Filtering out repeat purchases inside the same category highlights strong cross-category shifts, including **30,914** users moving from `electronics` to `construction` (**41.8%** of electronics cross-sell transitions), led at the subcategory level by `smartphone -> tools` (`21.1k` users).

### Architecture & Asset-Driven Flow

```text
[REES46 Monthly Archives: 2019-Oct.csv.gz .. 2020-Apr.csv.gz]
  │
  ▼  DAG 1: ecommerce_staging_monthly (@monthly, catchup=True, max_active_runs=1)
  ├── download_dataset (1 MB chunked download to datasets/)
  ├── ingest_raw_events (ClickHouse HTTP :8123 -> 01..03 SQL scripts)
  ├── dbt_build_staging (dbt build --select staging, monthly target_yyyymm)
  ├── check_ready_for_marts (ShortCircuitOperator >= 2020-04)
  └── emit_staging_asset ──▶ Asset("clickhouse://core/events")
                                │
                                ▼  DAG 2: ecommerce_marts_build
                                ├── dbt_build_downstream (dbt build --exclude staging)
                                └── refresh_superset_cache
                                      ├── PUT /api/v1/dataset/{id}/refresh (schema sync)
                                      └── POST /api/v1/cachekey/invalidate (cache clear)
                                            │
                                            ▼
                                [Apache Superset: 3-Tab Dashboard]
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

Because this is a local portfolio project rather than production infrastructure, simpler shortcuts were chosen intentionally:

1. **`BashOperator` + `dbt_venv` instead of Astronomer Cosmos:** Cosmos fits production per-model retries, while a single command is enough here without extra scheduler overhead.
2. **HTTP API (`urllib.request` on `:8123`) instead of `clickhouse-connect`:** Raw tasks only post SQL files (`01`–`03`) for server-side execution, so the standard library avoids extra client setup.
3. **Direct Superset REST calls (`PUT /refresh` + `POST /cachekey/invalidate`):** Syncs columns and clears cache without a BI-as-code tool; default credentials and CSRF-exempt JWT work because it runs only on localhost.
4. **Scoped DQ tests & Sankey prefixes:** Full-table `unique` tests are skipped on 411M+ rows in favor of `not_null`, `accepted_values`, and singular SQL assertions; `1st:` / `2nd:` prefixes avoid ECharts Sankey cycle errors.
5. **Data quality, quarantine & outlier audit:** Staging validates every raw row against `get_rejection_reasons()` (`invalid_price`, `invalid_user_id`, `invalid_product_id`, `empty_user_session`, `unknown_event_type`). Failing rows are not dropped but appended to `events_quarantine` together with their rejection reasons, and `core.events` is built only from valid rows with `SELECT DISTINCT` to remove duplicates. In the raw table, `714,465` of `411,709,736` rows (~0.17%) have a non-positive price; `core.events` contains none, and item prices there span `$0.13–$2,574.07`. Only `509` of `5.45M` purchase sessions exceed `$10k` (`194` exceed `20` items), so no ad-hoc outlier trimming is applied.
6. **Purchase granularity (no `order_id`):** The raw REES46 logs have no `order_id`, so a basket of several items appears as several `purchase` rows. Counts built on rows (`orders_count`, the `purchases` step in `funnel_daily`) therefore measure purchased items: `6,697,485` purchase events vs. `5,449,934` unique purchase sessions (`(user_id, user_session)`), i.e. about 22.9% more. Total GMV, cumulative LTV, `active_buyers`, retention and category migration are not affected (`uniqExact(user_id)` / `DISTINCT`). For the same reason, GMV divided by purchase events (`$300.21`) is the average item price; per purchase session it is about `$368.8`.
7. **Pipeline reconciliation test:** `assert_pipeline_dq_thresholds.sql` checks that `raw = quarantine + core + duplicates` and fails the dbt build if `core` or raw is empty, if the quarantine share exceeds 0.5% of raw rows, or if the implied duplicate count is negative or exceeds 0.5%.

### Repository Structure

```text
rees46-ecommerce-dwh-pipeline/
├── dags/
│   ├── ecommerce_staging_monthly.py  # Monthly download, ClickHouse load, staging dbt & Asset emit
│   └── ecommerce_marts_build.py          # Asset-triggered marts build & Superset API sync
├── dbt_cohort/
│   ├── macros/                       # DQ rules, schema naming, incremental & category macros
│   ├── models/                       # staging/, intermediate/, marts/, sources.yml
│   ├── tests/                        # assert_core_data_integrity.sql, assert_pipeline_dq_thresholds.sql
│   ├── dbt_project.yml
│   └── profiles.yml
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
   POSTGRES_DB=pg-airflow
   POSTGRES_USER=airflow
   POSTGRES_PASSWORD=airflow
   SUPERSET_USER=admin
   SUPERSET_PASSWORD=admin
   CLICKHOUSE_HOST=localhost
   ```
2. **Start the Docker Compose stack:**
   ```bash
   docker compose up -d
   ```
3. **Run ingestion & staging in Airflow (`http://localhost:8080`):** Enable `ecommerce_staging_monthly` to download and ingest `2019-Oct` through `2020-Apr`. When `2020-04` finishes, `emit_staging_asset` emits `clickhouse://core/events` and automatically starts `ecommerce_marts_build`.
4. **Open Superset (`http://localhost:8088`):** Sign in with `admin` / `admin`. If starting from an empty Superset metadata volume, zip the contents of `superset/dashboard_export/` and upload it via **Dashboards -> Import**.
