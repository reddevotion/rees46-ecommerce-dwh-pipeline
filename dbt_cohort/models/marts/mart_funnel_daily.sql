{{
    config(
        alias='funnel_daily',
        materialized='incremental',
        engine='SummingMergeTree()',
        partition_by='toYYYYMM(event_date)',
        order_by='(event_date, category_l1, category_l2, brand)',
        incremental_strategy='append'
    )
}}

SELECT
    event_date,
    event_month,
    category_l1,
    category_l2,
    brand,
    countIf(event_type = 'view') AS views,
    countIf(event_type = 'cart') AS carts,
    countIf(event_type = 'purchase') AS purchases,
    sumIf(price, event_type = 'purchase') AS revenue
FROM {{ ref('stg_events') }}
{% if is_incremental() %}
WHERE event_month NOT IN (
    SELECT DISTINCT event_month FROM {{ this }}
)
{% endif %}
GROUP BY event_date, event_month, category_l1, category_l2, brand
