SELECT check_name, failed_rows
FROM (
    SELECT 'missing_or_gapped_months_in_core' AS check_name,
           toInt64(
               uniqExact(event_month) < 7
               OR (dateDiff('month', min(event_month), max(event_month)) + 1) != uniqExact(event_month)
           ) AS failed_rows
    FROM {{ ref('stg_events') }}

    UNION ALL

    SELECT 'invalid_events_values' AS check_name,
           countIf(price <= 0 OR user_id = 0 OR product_id = 0
                   OR user_session = '' OR category_l1 = '' OR brand = '') AS failed_rows
    FROM {{ ref('stg_events') }}
)
WHERE failed_rows > 0