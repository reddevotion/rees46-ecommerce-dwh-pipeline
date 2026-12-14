{{
    config(
        alias='visitor_conversion_cohorts',
        engine='MergeTree()',
        order_by='(first_seen_month, month_number)'
    )
}}

WITH
    visitor_cohorts AS (
        SELECT
            first_seen_month,
            count() AS cohort_visitors
        FROM {{ ref('int_user_profiles') }}
        GROUP BY first_seen_month
    ),
    conversions_by_month AS (
        SELECT
            first_seen_month,
            toUInt8(dateDiff('month', first_seen_month, assumeNotNull(first_purchase_month))) AS month_number,
            count() AS new_buyers
        FROM {{ ref('int_user_profiles') }}
        WHERE total_purchases > 0
        GROUP BY first_seen_month, month_number
    )
SELECT
    v.first_seen_month AS first_seen_month,
    c.month_number AS month_number,
    v.cohort_visitors AS cohort_visitors,
    c.new_buyers AS new_buyers,
    round(c.new_buyers / v.cohort_visitors * 100, 2) AS conversion_rate,
    sum(c.new_buyers) OVER (PARTITION BY v.first_seen_month ORDER BY c.month_number) AS cumulative_buyers,
    round(cumulative_buyers / v.cohort_visitors * 100, 2) AS cumulative_conversion_rate
FROM conversions_by_month AS c
INNER JOIN visitor_cohorts AS v ON c.first_seen_month = v.first_seen_month