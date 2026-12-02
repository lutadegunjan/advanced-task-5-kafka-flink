CREATE TABLE coinbase_source (
    product_id STRING,
    event_timestamp TIMESTAMP_LTZ(3),
    sequence_num STRING,
    price DOUBLE,
    volume_24_h DOUBLE,
    WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'coinbase-ticker',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'task5-flink-validation',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.timestamp-format.standard' = 'ISO-8601'
);

EXPLAIN SELECT
    product_id,
    event_timestamp,
    sequence_num,
    price,
    volume_24_h
FROM coinbase_source;
