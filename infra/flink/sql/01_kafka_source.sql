-- Kafka source table consuming raw streaming events from events.raw.
CREATE TABLE IF NOT EXISTS kafka_events_raw (
    `event_id` STRING,
    `event_type` STRING,
    `user_id` INT,
    `timestamp` STRING,
    `schema_version` STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'events.raw',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-sql-initial',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);
