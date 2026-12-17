INSERT INTO raw.events (
    event_time, event_type, product_id, category_id,
    category_code, brand, price, user_id, user_session, _source_file
)
SELECT
    event_time, event_type, product_id, category_id,
    category_code, brand, price, user_id, user_session,
    _file AS _source_file
FROM file('{{ file_pattern }}', 'CSVWithNames', 'auto', 'gzip')
WHERE _file NOT IN (
    SELECT DISTINCT _source_file FROM raw.events
)
SETTINGS
    date_time_input_format = 'best_effort',
    input_format_parallel_parsing = 0;
