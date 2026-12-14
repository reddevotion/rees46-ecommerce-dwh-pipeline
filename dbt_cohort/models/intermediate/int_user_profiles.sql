{{
    config(
        alias='users',
        engine='MergeTree()',
        order_by='user_id'
    )
}}

WITH user_base AS (
    SELECT
        user_id,
        min(event_date) AS first_seen_date,
        min(event_month) AS first_seen_month,
        max(event_date) AS last_seen_date,
        nullIf(minIf(event_date, event_type = 'purchase'), toDate(0)) AS first_purchase_date,
        nullIf(minIf(event_month, event_type = 'purchase'), toDate(0)) AS first_purchase_month,
        nullIf(maxIf(event_date, event_type = 'purchase'), toDate(0)) AS last_purchase_date,
        coalesce(nullIf(argMinIf(category_l1, event_time, event_type = 'purchase'), ''), 'none') AS first_purchase_category_l1,
        coalesce(nullIf(argMinIf(category_l2, event_time, event_type = 'purchase'), ''), 'none') AS first_purchase_category_l2,
        coalesce(nullIf(argMinIf(brand, event_time, event_type = 'purchase'), ''), 'none') AS first_purchase_brand,
        argMinIf(price, event_time, event_type = 'purchase') AS first_purchase_price,
        countIf(event_type = 'view') AS total_views,
        countIf(event_type = 'cart') AS total_carts,
        countIf(event_type = 'purchase') AS total_purchases,
        sumIf(price, event_type = 'purchase') AS total_revenue
    FROM {{ ref('stg_events') }}
    GROUP BY user_id
)
SELECT
    u.user_id,
    u.first_seen_date,
    u.first_seen_month,
    u.last_seen_date,
    u.first_purchase_date,
    u.first_purchase_month,
    u.last_purchase_date,
    u.first_purchase_category_l1,
    u.first_purchase_category_l2,
    u.first_purchase_brand,
    u.first_purchase_price,
    multiIf(
        u.total_purchases = 0, 'none',
        u.first_purchase_price <= coalesce(st.p33_price, ct.p33_price), 'Budget (Bottom 33%)',
        u.first_purchase_price <= coalesce(st.p66_price, ct.p66_price), 'Mid-range (33%–66%)',
        'Premium (Top 33%)'
    ) AS first_purchase_price_tier,
    u.total_views,
    u.total_carts,
    u.total_purchases,
    u.total_revenue
FROM user_base AS u
LEFT JOIN {{ ref('int_category_thresholds') }} AS st
    ON u.first_purchase_category_l1 = st.category_l1
   AND u.first_purchase_category_l2 = st.cat_l2
   AND st.cat_l2 != 'all'
LEFT JOIN {{ ref('int_category_thresholds') }} AS ct
    ON u.first_purchase_category_l1 = ct.category_l1
   AND ct.cat_l2 = 'all'
