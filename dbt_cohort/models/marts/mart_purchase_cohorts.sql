{{
    config(alias='purchase_cohorts',
    engine='MergeTree()',
    order_by='(cohort_month, first_purchase_category_l1, first_purchase_price_tier, month_number)')
}}

WITH
    (SELECT min(event_month) FROM {{ ref('stg_events') }}) AS min_dataset_month,
    (SELECT max(event_month) FROM {{ ref('stg_events') }}) AS max_dataset_month,
    assumeNotNull(toUInt64(dateDiff('month', min_dataset_month, max_dataset_month) + 1)) AS total_months,
    cohort_sizes AS (
        SELECT
            assumeNotNull(first_purchase_month) AS cohort_month,
            first_purchase_category_l1,
            first_purchase_price_tier,
            count() AS cohort_size
        FROM {{ ref('int_user_profiles') }}
        WHERE total_purchases > 0
        GROUP BY cohort_month, first_purchase_category_l1, first_purchase_price_tier
    ),
    cohort_grid AS (
        SELECT
            s.cohort_month,
            s.first_purchase_category_l1,
            s.first_purchase_price_tier,
            s.cohort_size,
            toUInt8(n.number) AS month_number
        FROM cohort_sizes AS s
        CROSS JOIN numbers(total_months) AS n
        WHERE addMonths(s.cohort_month, n.number) <= max_dataset_month
    ),
    monthly_activity AS (
        SELECT
            assumeNotNull(u.first_purchase_month) AS cohort_month,
            u.first_purchase_category_l1,
            u.first_purchase_price_tier,
            toUInt8(dateDiff('month', assumeNotNull(u.first_purchase_month), e.event_month)) AS month_number,
            uniqExact(e.user_id) AS active_buyers,
            count() AS orders_count,
            sum(e.price) AS cohort_revenue
        FROM {{ ref('stg_events') }} AS e
        INNER JOIN {{ ref('int_user_profiles') }} AS u ON e.user_id = u.user_id
        WHERE e.event_type = 'purchase'
          AND u.total_purchases > 0
        GROUP BY cohort_month, u.first_purchase_category_l1, u.first_purchase_price_tier, month_number
    )
SELECT
    g.cohort_month as cohort_month,
    g.first_purchase_category_l1 as first_purchase_category_l1,
    g.first_purchase_price_tier as first_purchase_price_tier,
    g.month_number as month_number,
    g.cohort_size as cohort_size,
    coalesce(a.active_buyers, 0) AS active_buyers,
    round(coalesce(a.active_buyers, 0) / g.cohort_size * 100, 2) AS retention_rate,
    coalesce(a.orders_count, 0) AS orders_count,
    coalesce(a.cohort_revenue, 0) AS cohort_revenue,
    sum(coalesce(a.cohort_revenue, 0)) OVER (
        PARTITION BY g.cohort_month, g.first_purchase_category_l1, g.first_purchase_price_tier
        ORDER BY g.month_number
    ) AS cumulative_revenue,
    round(cumulative_revenue / g.cohort_size, 2) AS ltv_per_user
FROM cohort_grid AS g
LEFT JOIN monthly_activity AS a
    ON g.cohort_month = a.cohort_month
   AND g.first_purchase_category_l1 = a.first_purchase_category_l1
   AND g.first_purchase_price_tier = a.first_purchase_price_tier
   AND g.month_number = a.month_number