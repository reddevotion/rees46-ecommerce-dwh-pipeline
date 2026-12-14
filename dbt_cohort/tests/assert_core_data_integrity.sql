SELECT
    check_name,
    failed_rows
FROM
(
    SELECT 'core_users_empty' AS check_name,
           toInt64(count() = 0) AS failed_rows
    FROM {{ ref('int_user_profiles') }}

    UNION ALL

    SELECT 'missing_or_gapped_months_in_core' AS check_name,
           toInt64(
               uniqExact(event_month) < 7
               OR (dateDiff('month', min(event_month), max(event_month)) + 1) != uniqExact(event_month)
           ) AS failed_rows
    FROM {{ ref('stg_events') }}

    UNION ALL

    SELECT 'invalid_events_values' AS check_name,
           countIf(
               price <= 0
               OR user_id = 0
               OR product_id = 0
               OR user_session = ''
               OR category_l1 = ''
               OR brand = ''
           ) AS failed_rows
    FROM {{ ref('stg_events') }}

    UNION ALL

    SELECT 'zero_dates_in_core_users' AS check_name,
           countIf(first_purchase_date = '1970-01-01' OR last_purchase_date = '1970-01-01') AS failed_rows
    FROM {{ ref('int_user_profiles') }}
)
WHERE failed_rows > 0
