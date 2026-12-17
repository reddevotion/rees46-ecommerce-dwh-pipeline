SELECT
    check_name,
    failed_rows
FROM
(
    SELECT 'core_users_empty' AS check_name,
           toInt64(count() = 0) AS failed_rows
    FROM {{ ref('int_user_profiles') }}

    UNION ALL

    SELECT 'zero_dates_in_core_users' AS check_name,
           countIf(first_purchase_date = '1970-01-01'
                   OR last_purchase_date = '1970-01-01') AS failed_rows
    FROM {{ ref('int_user_profiles') }}

    UNION ALL

    SELECT 'first_purchase_after_last_purchase' AS check_name,
           countIf(first_purchase_date > last_purchase_date) AS failed_rows
    FROM {{ ref('int_user_profiles') }}
)
WHERE failed_rows > 0