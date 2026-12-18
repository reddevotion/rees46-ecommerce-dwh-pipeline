# E-Commerce Воронка, Когортный Retention и LTV DWH (ClickHouse + dbt + Airflow 3 + Superset)

🌐 **Язык:** [English](README.md) | **Русский**

### О проекте

Сквозной проект по аналитике и инженерии данных на **411M+ событий REES46** (октябрь 2019 — апрель 2020). Пайплайн строит слои витрин в **ClickHouse** для анализа воронки, удержания когорт, кумулятивного LTV и кросс-категорийных переходов. Помесячная загрузка и инкрементальный staging оркестрируются в **Apache Airflow 3**, запускают сборку витрин **dbt** через **Asset** (`clickhouse://core/events`) и **Astronomer Cosmos** (отдельные задачи `run` и `test` на каждую модель) и автоматически обновляют метаданные и кэш **Apache Superset**.

- **Масштаб данных:** **411M+** сырых событий (`2019-Oct` — `2020-Apr`) | **6,656,911** событий покупки (≈ **5.45M** уникальных сессий с покупкой) | **$2.00B** общий GMV
- **BI-слой:** интерактивный дашборд **Apache Superset** из 3 вкладок с автоимпортом при старте и настроенными Native Filters (`Price Tier`, `Category (Funnel & Cross-Sell)`, `Date Range`)

### Ключевые выводы

1. **Воронка и удержание:** итоговая конверсия воронки составляет **1.74%** (`385M` просмотров в витрине воронки), а среднее удержание покупателей в 1-й месяц — **19.67%**.
2. **Динамика когорт:** максимальный Retention 1-го месяца показала когорта октября 2019 (**26.30%**); последующие когорты (декабрь 2019 — март 2020) стабилизировались в диапазоне **15.13%–18.36%**.
3. **LTV по категориям и ценовым сегментам:** покупатели с первой покупкой в `construction` (`622k`) принесли **\$472M** выручки (LTV **\$758.74**), а в `electronics` (`471k`) — **\$363M** (LTV **\$770.28**).
4. **Кросс-продажи в 1-й месяц:** после исключения повторных покупок внутри одной категории выделяется переход из `electronics` в `construction` (**30 914** пользователей, **41.8%** кросс-продаж электроники), а на уровне подкатегорий лидирует связка `smartphone -> tools` (`21.1k` пользователей).

### Архитектура и поток данных

```text
[Ежемесячные архивы REES46: 2019-Oct.csv.gz .. 2020-Apr.csv.gz]
  │
  ▼  DAG 1: ecommerce_staging_monthly (@monthly, catchup=True, max_active_runs=1, depends_on_past)
  ├── download_dataset (загрузка кусками по 1 МБ в datasets/)
  ├── ingest_raw_events (HTTP ClickHouse :8123, учётные данные из env -> SQL-скрипты 01..03)
  ├── dbt_build_staging (BashOperator: dbt build --select staging, месяц target_yyyymm)
  ├── check_ready_for_marts (ShortCircuitOperator >= 2020-04)
  └── emit_staging_asset ──▶ Asset("clickhouse://core/events")
                                │
                                ▼  DAG 2: ecommerce_marts_build (Astronomer Cosmos)
                                ├── dbt_dq_gate_tests (сверка raw = карантин + core + дубликаты)
                                ├── dbt_build_downstream (DbtTaskGroup: задачи run + test для каждой модели)
                                │     int_category_thresholds, int_user_profiles (+ test),
                                │     mart_funnel_daily, mart_purchase_cohorts,
                                │     mart_visitor_cohorts, mart_category_migration
                                └── refresh_superset_cache
                                      ├── PUT /api/v1/dataset/{id}/refresh (синхронизация схемы)
                                      └── POST /api/v1/cachekey/invalidate (сброс кэша)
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

Это локальный портфолио-проект, а не продакшен-инфраструктура, поэтому часть решений намеренно упрощена:

1. **Cosmos для витрин, `BashOperator` для staging:** DAG с витринами использует **Astronomer Cosmos** (`DbtTaskGroup`, `DbtTestLocalOperator`, рендеринг по заранее собранному `manifest.json`): каждая модель и её тесты — отдельные задачи Airflow со своим статусом, логами и ретраями, а упавший тест останавливает зависимые модели. Ежемесячный staging-DAG оставлен с одной командой `dbt build --select staging`: она запускается раз в месяц с переменной `target_yyyymm` при `catchup=True`, `depends_on_past=True` и `max_active_runs=1`, поэтому задачи по каждой модели добавили бы нагрузку на планировщик почти без пользы.
2. **HTTP API (`urllib.request`, порт `:8123`) вместо `clickhouse-connect`:** сырые задачи только отправляют SQL-файлы (`01`–`03`) на выполнение на стороне сервера, поэтому хватает стандартной библиотеки. Учётные данные ClickHouse читаются из переменных окружения и передаются заголовками `X-ClickHouse-User` / `X-ClickHouse-Key`, а при загрузке `.csv.gz` в ClickHouse `26.8` отключается параллельный парсинг (`input_format_parallel_parsing = 0`), чтобы избежать ложного сбоя `CANNOT_DECOMPRESS` на потоковом gzip.
3. **Прямые вызовы REST API Superset (`PUT /refresh` + `POST /cachekey/invalidate`):** синхронизируют колонки и сбрасывают кэш без отдельного BI-as-code инструмента; учётные данные берутся из переменных окружения, а все порты привязаны к `127.0.0.1`.
4. **Точечные DQ-тесты и префиксы Sankey:** полнотабличные тесты `unique` на 411M+ строк пропущены в пользу `not_null`, `accepted_values` и singular SQL-проверок; префиксы `1st:` / `2nd:` помогают избежать ошибок циклов в ECharts Sankey.
5. **Качество данных, карантин и проверка выбросов:** на этапе staging каждая сырая строка проверяется правилами `get_rejection_reasons()` (`invalid_price`, `invalid_user_id`, `invalid_product_id`, `empty_user_session`, `unknown_event_type`). Строки, не прошедшие проверку, не удаляются, а добавляются в `events_quarantine` вместе с причинами отбраковки, а `core.events` строится только из валидных строк с `SELECT DISTINCT` для удаления дубликатов. В сырой таблице у `714,465` из `411,709,736` строк (~0,17%) цена неположительная; в `core.events` таких строк нет, цены позиций там лежат в диапазоне `$0.13–$2,574.07`. Лишь `509` из `5.45M` сессий с покупкой превышают `$10k` (`194` содержат больше `20` позиций), поэтому искусственная обрезка хвоста не применяется.
6. **Гранулярность покупок (нет `order_id`):** в сырых логах REES46 нет `order_id`, поэтому корзина из нескольких товаров записывается несколькими строками `purchase`. Метрики по строкам (`orders_count`, шаг `purchases` в `funnel_daily`) считают купленные позиции: `6,697,485` событий покупки против `5,449,934` уникальных сессий с покупкой (`(user_id, user_session)`), то есть примерно на 22,9% больше. На общий GMV, кумулятивный LTV, `active_buyers`, retention и миграцию категорий это не влияет (`uniqExact(user_id)` / `DISTINCT`). По той же причине GMV, делённый на события покупки (`$300.21`), — это средняя цена позиции; на сессию с покупкой выходит около `$368.8`.
7. **Тест сверки пайплайна:** `assert_pipeline_dq_thresholds.sql` проверяет баланс `raw = карантин + core + дубликаты` и роняет dbt-сборку, если `raw` или `core` пусты, доля карантина превышает 0,5% сырых строк, а число дубликатов отрицательное или больше 0,5%.
8. **Проверки качества до сборки:** в DAG с витринами `dbt_dq_gate_tests` выполняется до любой модели. Проверки по `int_user_profiles` идут в собственной задаче `test` этой модели, поэтому витрины ждут их и не пересобираются на плохих данных. Тесты по всему набору данных исключены из ежемесячной staging-сборки, так как они осмысленны только когда загружены все месяцы.
9. **Docker Compose из отдельных сервисов и `.env.example`:** прежний `airflow standalone` заменён сервисами `airflow-init`, `airflow-api-server`, `airflow-scheduler` и `airflow-dag-processor` (`LocalExecutor`) с health-проверками и условиями `depends_on`. Все учётные данные и ключи (ClickHouse, Postgres, Fernet- и JWT/API-ключи Airflow, Superset) читаются из `.env`, а в репозитории лежит только шаблон `.env.example` со значениями по умолчанию и заглушками для локального запуска. Образы ClickHouse и Postgres закреплены по digest, код монтируется с `:ro,z`, а опубликованные порты привязаны к `127.0.0.1`.
10. **Собственный образ Airflow с изолированным окружением dbt:** `Dockerfile` расширяет `apache/airflow`, устанавливает Astronomer Cosmos и создаёт отдельное виртуальное окружение (`dbt_venv`) для `dbt-core` и `dbt-clickhouse`, чтобы зависимости dbt не конфликтовали с Airflow. Cosmos запускает бинарник из `dbt_venv` через `ExecutionMode.LOCAL` и `dbt_executable_path` (без создания временного venv на каждую задачу), артефакты `target/` и `logs/` уведены в общий том `airflow-logs-volume`, версии вынесены в `ARG`, а смонтированная папка `plugins/` позволяет добавлять общие утилиты.
11. **Воспроизводимая инициализация:** при первом запуске выполняются два скрипта: инициализация Postgres (создаёт отдельные базы метаданных и пользователей для Airflow и Superset) и `superset_init.sh` (настраивает Superset, создаёт базу `dm` при необходимости, подставляет `CLICKHOUSE_USER` и `CLICKHOUSE_PASSWORD` из окружения в YAML подключения при упаковке архива с фиксированной датой `1980-01-01` для совместимости с Windows bind-mount и импортирует дашборд из `superset/dashboard_export/`).

### Структура репозитория

```text
rees46-ecommerce-dwh-pipeline/
├── dags/
│   ├── ecommerce_staging_monthly.py  # Скачивание, загрузка в ClickHouse, staging dbt и Asset
│   └── ecommerce_marts_build.py      # Сборка витрин через Cosmos по Asset, DQ-проверки и синхронизация Superset
├── dbt_cohort/
│   ├── macros/                       # DQ-правила, схемы, инкрементальные и категорийные макросы
│   ├── models/                       # staging/, intermediate/, marts/, sources.yml
│   ├── tests/                        # assert_core_data_integrity.sql, assert_int_user_profiles_integrity.sql, assert_pipeline_dq_thresholds.sql
│   ├── dbt_project.yml
│   └── profiles.yml
├── plugins/                          # Общие утилиты Airflow (монтируются только для чтения)
├── scripts/
│   ├── postgres-init/                # Создаёт базы метаданных и пользователей Airflow и Superset
│   └── superset_init.sh              # Настройка Superset и импорт дашборда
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
   Ключи генерируются локально:
   ```bash
   python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"  
   ```
   Необязательные: `AIRFLOW_UID`, `AIRFLOW_PORT`, `SUPERSET_PORT`, `CLICKHOUSE_HTTP_PORT`, `CLICKHOUSE_TCP_PORT`.
2. **Соберите и запустите стек** (первая сборка устанавливает Cosmos и виртуальное окружение dbt):
   ```bash
   docker compose up -d --build
   ```
   `airflow-init` применяет миграции БД метаданных и парсит dbt-проект, а `superset-init` настраивает Superset и импортирует дашборд до запуска веб-сервисов.
3. **Запустите загрузку и staging в Airflow (`http://localhost:8080`):** войдите как `admin` с паролем `AIRFLOW_ADMIN_PASSWORD`. DAG'и создаются на паузе, поэтому включите оба: `ecommerce_staging_monthly` и `ecommerce_marts_build`. Staging-DAG скачивает и загружает данные с `2019-Oct` по `2020-Apr`. Когда завершится `2020-04`, `emit_staging_asset` публикует `clickhouse://core/events` и запускает `ecommerce_marts_build`.
4. **Откройте Superset (`http://localhost:8088`):** войдите с `SUPERSET_USER` / `SUPERSET_PASSWORD`. Дашборд импортируется автоматически скриптом `superset-init`; если импорт не сработал на пустом томе метаданных, заархивируйте содержимое `superset/dashboard_export/` и загрузите через **Dashboards -> Import**.
5. **Необязательно, запуск dbt вручную:**
   ```bash
   docker compose --profile dbt-cli run --rm dbt build --select staging
   ```