{{
    config(
        alias='category_migration',
        engine='MergeTree()',
        order_by='(first_category_l1, first_category_l2, returned_users)'
    )
}}

WITH
    month1_purchases AS (
        SELECT DISTINCT
            u.first_purchase_category_l1 AS first_category_l1,
            u.first_purchase_category_l2 AS first_category_l2,
            e.category_l1 AS next_category_l1,
            e.category_l2 AS next_category_l2,
            e.user_id
        FROM {{ ref('stg_events') }} AS e
        INNER JOIN {{ ref('int_user_profiles') }} AS u ON e.user_id = u.user_id
        WHERE e.event_type = 'purchase'
          AND u.total_purchases > 0
          AND dateDiff('month', assumeNotNull(u.first_purchase_month), e.event_month) = 1
          AND u.first_purchase_category_l2 != 'unknown'
          AND e.category_l2 != 'unknown'
    ),
    pair_counts AS (
        SELECT
            first_category_l1,
            first_category_l2,
            next_category_l1,
            next_category_l2,
            count() AS returned_users
        FROM month1_purchases
        GROUP BY first_category_l1, first_category_l2, next_category_l1, next_category_l2
    )
SELECT
    first_category_l1,
    first_category_l2,
    concat('1st: ', first_category_l1) AS source_category_l1,
    next_category_l1,
    next_category_l2,
    concat('2nd: ', next_category_l1) AS target_category_l1,
    returned_users,
    round(
        returned_users / sum(returned_users) OVER (PARTITION BY first_category_l1, first_category_l2) * 100,
        2
    ) AS transition_share_pct
FROM pair_counts