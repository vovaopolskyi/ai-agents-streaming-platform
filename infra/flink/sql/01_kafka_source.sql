-- Kafka source table mapping all v1.0 JSON event fields from events.raw.
CREATE TABLE IF NOT EXISTS kafka_events_raw (
    `event_id` STRING,
    `event_type` STRING,
    `user_id` INT,
    `amount` INT,
    `page` STRING,
    `element` STRING,
    `duration_ms` INT,
    `timestamp` STRING,
    `schema_version` STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'events.raw',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-sql-initial',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'false'
);
