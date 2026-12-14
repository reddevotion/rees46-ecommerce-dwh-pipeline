{{
    config(
        alias='events_quarantine',
        engine='MergeTree()',
        partition_by='toYYYYMM(event_time)',
        order_by='(event_time, user_id)',
        incremental_strategy='append'
    )
}}

SELECT
    event_time,
    event_type,
    product_id,
    category_id,
    category_code,
    brand,
    price,
    user_id,
    user_session,
    {{ get_rejection_reasons() }} AS rejection_reasons,
    now('UTC') AS quarantined_at
FROM {{ source('raw', 'events') }}
WHERE notEmpty(rejection_reasons)
{{ filter_target_month('event_time', 'event_month') }}