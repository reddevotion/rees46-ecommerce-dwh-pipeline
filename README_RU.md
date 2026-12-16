# E-Commerce Воронка, Когортный Retention и LTV DWH (ClickHouse + dbt + Airflow 3 + Superset)

🌐 **Язык:** [English](README.md) | **Русский**

### О проекте

Сквозной проект по аналитике и инженерии данных на **411M+ событий REES46** (октябрь 2019 — апрель 2020). Пайплайн строит слои витрин в **ClickHouse** для анализа воронки, удержания когорт, кумулятивного LTV и кросс-категорийных переходов. Помесячная загрузка и инкрементальный staging оркестрируются в **Apache Airflow 3**, запускают сборку витрин **dbt** через **Asset** (`clickhouse://core/events`) и автоматически обновляют метаданные и кэш **Apache Superset**.

- **Масштаб данных:** **411M+** сырых событий (`2019-Oct` — `2020-Apr`) | **6,697,485** событий покупки (≈ **5.45M** уникальных сессий с покупкой) | **\$2.01B** общий GMV
- **BI-слой:** интерактивный дашборд **Apache Superset** из 3 вкладок с настроенными Native Filters (`Price Tier`, `Category (Funnel & Cross-Sell)`, `Date Range`)

### Ключевые выводы

1. **Воронка и удержание:** итоговая конверсия воронки составляет **1.74%** (`385M` просмотров в витрине воронки), а среднее удержание покупателей в 1-й месяц — **19.67%**.
2. **Динамика когорт:** максимальный Retention 1-го месяца показала когорта октября 2019 (**26.30%**); последующие когорты (декабрь 2019 — март 2020) стабилизировались в диапазоне **15.13%–18.36%**.
3. **LTV по категориям и ценовым сегментам:** покупатели с первой покупкой в `construction` (`622k`) принесли **\$472M** выручки (LTV **\$758.74**), а в `electronics` (`471k`) — **\$363M** (LTV **\$770.28**).
4. **Кросс-продажи в 1-й месяц:** после исключения повторных покупок внутри одной категории выделяется переход из `electronics` в `construction` (**30 914** пользователей, **41.8%** кросс-продаж электроники), а на уровне подкатегорий лидирует связка `smartphone -> tools` (`21.1k` пользователей).

### Архитектура и поток данных

```text
[Архивы REES46 по месяцам: 2019-Oct.csv.gz .. 2020-Apr.csv.gz]
  │
  ▼  DAG 1: ecommerce_staging_monthly (@monthly, catchup=True, max_active_runs=1)
  ├── download_dataset (скачивание чанками по 1 МБ в datasets/)
  ├── ingest_raw_events (ClickHouse HTTP :8123 -> скрипты 01..03)
  ├── dbt_build_staging (dbt build --select staging по target_yyyymm)
  ├── check_ready_for_marts (ShortCircuitOperator >= 2020-04)
  └── emit_staging_asset ──▶ Asset("clickhouse://core/events")
                                │
                                ▼  DAG 2: ecommerce_marts_build
                                ├── dbt_build_downstream (dbt build --exclude staging)
                                └── refresh_superset_cache
                                      ├── PUT /api/v1/dataset/{id}/refresh (схема)
                                      └── POST /api/v1/cachekey/invalidate (кэш)
                                            │
                                            ▼
                                [Apache Superset: дашборд из 3 вкладок]
```

### Превью дашборда

#### Вкладка 1: Acquisition & Seasonality
![Acquisition & Seasonality](images/tab1_acquisition.jpg)

#### Вкладка 2: LTV & Price Segments
![LTV & Price Segments](images/tab2_ltv.jpg)

#### Вкладка 3: Cross-Sell & Funnel
![Cross-Sell & Funnel](images/tab3_cross_sell.jpg)

### Превью dbt Docs и графа зависимостей

#### Обзор проекта (Project View)
![dbt Docs Project View](images/dbt_docs_project_view.png)

#### Граф зависимостей (Lineage Graph)
![dbt Docs Lineage Graph](images/dbt_docs_lineage_graph.png)

#### Схема базы данных (Database View)
![dbt Docs Database View](images/dbt_docs_db_view.png)

### Инженерные решения и компромиссы

Поскольку это локальный портфолио-проект, а не продакшн, выбраны более простые решения:

1. **`BashOperator` + `dbt_venv` вместо Astronomer Cosmos:** Cosmos нужен в проде для ретраев по моделям, а здесь хватает одной команды без лишней нагрузки на scheduler.
2. **HTTP API (`urllib.request` на `:8123`) вместо `clickhouse-connect`:** загрузка лишь отправляет SQL-файлы (`01`–`03`) на сервер, поэтому хватает стандартной библиотеки.
3. **Прямые вызовы Superset REST API (`PUT /refresh` + `POST /cachekey/invalidate`):** обновляют схему и кэш без BI-as-code; простые пароли и JWT без CSRF допустимы для localhost.
4. **Облегченные DQ-тесты и префиксы Sankey:** вместо `unique` на 411M+ строк оставлены `not_null`, `accepted_values` и сингулярные SQL-тесты; префиксы `1st:` / `2nd:` обходят циклы в ECharts Sankey.
5. **Качество данных, карантин и проверка выбросов:** на этапе staging каждая сырая строка проверяется правилами `get_rejection_reasons()` (`invalid_price`, `invalid_user_id`, `invalid_product_id`, `empty_user_session`, `unknown_event_type`). Строки, не прошедшие проверку, не удаляются, а добавляются в `events_quarantine` вместе с причинами отбраковки, а `core.events` строится только из валидных строк с `SELECT DISTINCT` для удаления дубликатов. В сырой таблице у `714,465` из `411,709,736` строк (~0,17%) цена неположительная; в `core.events` таких строк нет, цены позиций там лежат в диапазоне `$0.13–$2,574.07`. Лишь `509` из `5.45M` сессий с покупкой превышают `$10k` (`194` содержат больше `20` позиций), поэтому искусственная обрезка хвоста не применяется.
6. **Гранулярность покупок (нет `order_id`):** в сырых логах REES46 нет `order_id`, поэтому корзина из нескольких товаров записывается несколькими строками `purchase`. Метрики по строкам (`orders_count`, шаг `purchases` в `funnel_daily`) считают купленные позиции: `6,697,485` событий покупки против `5,449,934` уникальных сессий с покупкой (`(user_id, user_session)`), то есть примерно на 22,9% больше. На общий GMV, кумулятивный LTV, `active_buyers`, retention и миграцию категорий это не влияет (`uniqExact(user_id)` / `DISTINCT`). По той же причине GMV, делённый на события покупки (`$300.21`), — это средняя цена позиции; на сессию с покупкой выходит около `$368.8`.
7. **Тест сверки пайплайна:** `assert_pipeline_dq_thresholds.sql` проверяет баланс `raw = карантин + core + дубликаты` и роняет dbt-сборку, если raw или `core` пусты, доля карантина превышает 0,5% сырых строк, а число дубликатов отрицательное или больше 0,5%.

### Структура репозитория

```text
rees46-ecommerce-dwh-pipeline/
├── dags/
│   ├── ecommerce_staging_monthly.py  # Скачивание, загрузка в ClickHouse, staging dbt и Asset
│   └── ecommerce_marts_build.py      # Сборка витрин по Asset и обновление Superset API
├── dbt_cohort/
│   ├── macros/                       # DQ-правила, схемы, инкрементальные и категорийные макросы
│   ├── models/                       # staging/, intermediate/, marts/, sources.yml
│   ├── tests/                        # assert_core_data_integrity.sql, assert_pipeline_dq_thresholds.sql
│   ├── dbt_project.yml
│   └── profiles.yml
├── images/
├── sql/                              # DDL ClickHouse, загрузка raw (01..03) и вспомогательные скрипты
├── superset/
│   └── dashboard_export/             # Экспортированные YAML-файлы дашборда
├── .env.example
├── docker-compose.yaml               # ClickHouse, Postgres, Airflow 3 и Superset
├── Dockerfile
├── Dockerfile.superset
├── superset_config.py
├── README.md
└── README_RU.md
```

### Локальный запуск

1. **Скопируйте `.env.example` в `.env`:**
   ```bash
   cp .env.example .env
   ```
   Значения по умолчанию из `.env.example`:
   ```env
   POSTGRES_DB=pg-airflow
   POSTGRES_USER=airflow
   POSTGRES_PASSWORD=airflow
   SUPERSET_USER=admin
   SUPERSET_PASSWORD=admin
   CLICKHOUSE_HOST=localhost
   ```
2. **Поднимите контейнеры через Docker Compose:**
   ```bash
   docker compose up -d
   ```
3. **Запустите пайплайн в Airflow (`http://localhost:8080`):** включите `ecommerce_staging_monthly` для загрузки `2019-Oct` — `2020-Apr`. После завершения `2020-04` задача `emit_staging_asset` выпустит `clickhouse://core/events` и автоматически запустит `ecommerce_marts_build`.
4. **Откройте Superset (`http://localhost:8088`):** вход `admin` / `admin`. При чистой базе метаданных упакуйте содержимое `superset/dashboard_export/` в `.zip` и загрузите через **Dashboards -> Import**.
