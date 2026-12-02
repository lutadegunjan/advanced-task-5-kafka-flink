CREATE TABLE clickhouse_probe (
    product_id STRING,
    event_timestamp TIMESTAMP(3),
    sequence_num STRING,
    price DOUBLE,
    volume_24_h DOUBLE
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:clickhouse://medallion-clickhouse:8123/task5',
    'table-name' = 'coinbase_ticker',
    'username' = 'default',
    'password' = '',
    'driver' = 'com.clickhouse.jdbc.ClickHouseDriver'
);

SELECT COUNT(*) FROM clickhouse_probe;
