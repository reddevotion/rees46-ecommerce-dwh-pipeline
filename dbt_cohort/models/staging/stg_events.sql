{{
    config(
        alias='events',
        engine='MergeTree()',
        partition_by='toYYYYMM(event_time)',
        order_by='(event_type, event_month, category_l1, user_id)',
        incremental_strategy='append',
        pre_hook=[
            "{% if is_incremental() %}ALTER TABLE {{ this }} DROP PARTITION '{{ var(\"target_yyyymm\") }}'{% endif %}"
        ],
    )
}}

WITH splitByChar('.', category_code) AS cats
SELECT DISTINCT
    event_time,
    toDate(event_time) AS event_date,
    toStartOfMonth(event_date) AS event_month,
    event_type,
    product_id,
    category_id,
    {{ parse_category_levels('cats', 4) }},
    if(brand = '', 'unknown', brand) AS brand,
    price,
    user_id,
    user_session
FROM {{ source('raw', 'events') }}
WHERE empty({{ get_rejection_reasons() }})
{{ filter_target_month('event_time', 'event_month') }}