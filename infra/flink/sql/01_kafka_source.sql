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
    `schema_version` STRING,
    `proc_time` AS PROCTIME(),
    `event_time` AS TRY_CAST(
        CASE
            WHEN REGEXP(NULLIF(TRIM(`timestamp`), ''), '(Z|\+00:00)$') THEN
                REGEXP_REPLACE(
                    REGEXP_REPLACE(NULLIF(TRIM(`timestamp`), ''), 'T', ' '),
                    '(Z|\+00:00)$',
                    ''
                )
            ELSE NULL
        END AS TIMESTAMP_LTZ(3)
    ),
    WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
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
