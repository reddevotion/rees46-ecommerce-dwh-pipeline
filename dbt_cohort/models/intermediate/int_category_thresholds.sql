{{
    config(
        alias='category_price_thresholds',
        engine='MergeTree()',
        order_by='(category_l1, cat_l2)'
    )
}}

SELECT
    category_l1,
    if(grouping(category_l2) = 1, 'all', category_l2) AS cat_l2,
    toDecimal64(quantiles(0.33, 0.66)(price)[1], 2) AS p33_price,
    toDecimal64(quantiles(0.33, 0.66)(price)[2], 2) AS p66_price
FROM {{ ref('stg_events') }}
WHERE event_type = 'purchase'
GROUP BY GROUPING SETS (
    (category_l1, category_l2),
    (category_l1)
)
HAVING cat_l2 = 'all'
    OR (cat_l2 != 'unknown' AND count() >= 30)