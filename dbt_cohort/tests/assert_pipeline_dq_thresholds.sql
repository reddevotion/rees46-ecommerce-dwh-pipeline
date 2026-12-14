WITH
    (SELECT toInt64(count()) FROM {{ source('raw', 'events') }}) AS raw_cnt,
    (SELECT toInt64(count()) FROM {{ ref('stg_events_quarantine') }}) AS quar_cnt,
    (SELECT toInt64(count()) FROM {{ ref('stg_events') }}) AS core_cnt,
    (raw_cnt - quar_cnt - core_cnt) AS dup_cnt,
    greatest(raw_cnt, 1) AS safe_raw_cnt
SELECT
    check_name,
    failed_rows
FROM
(
    SELECT 'raw_or_core_empty' AS check_name,
           toInt64(raw_cnt = 0 OR core_cnt = 0) AS failed_rows

    UNION ALL

    SELECT 'quarantine_ratio_exceeded' AS check_name,
           toInt64((quar_cnt / safe_raw_cnt) > 0.005) AS failed_rows

    UNION ALL

    SELECT 'duplicate_ratio_out_of_bounds' AS check_name,
           toInt64(dup_cnt < 0 OR (dup_cnt / safe_raw_cnt) > 0.005) AS failed_rows
)
WHERE failed_rows > 0
