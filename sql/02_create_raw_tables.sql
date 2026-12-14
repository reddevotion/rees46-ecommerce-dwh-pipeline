CREATE TABLE IF NOT EXISTS raw.events (
    event_time DateTime('UTC'),
    event_type LowCardinality(String),
    product_id UInt32,
    category_id UInt64,
    category_code LowCardinality(String),
    brand LowCardinality(String),
    price Decimal(10, 2),
    user_id UInt32,
    user_session String,
    _source_file LowCardinality(String)
)

ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, user_id);