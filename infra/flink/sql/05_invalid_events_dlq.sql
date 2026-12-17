-- Dead-letter Kafka sink routing contract-invalid JSON events to events.dlq.
CREATE TABLE IF NOT EXISTS kafka_events_dlq (
    `event_id` STRING,
    `event_type` STRING,
    `user_id` INT,
    `raw_timestamp` STRING,
    `schema_version` STRING,
    `rejection_reason` STRING,
    `detected_at` TIMESTAMP_LTZ(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'events.dlq',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json'
);

INSERT INTO kafka_events_dlq
SELECT
    `event_id`,
    `event_type`,
    `user_id`,
    `timestamp` AS raw_timestamp,
    `schema_version`,
    CASE
        WHEN `event_id` IS NULL OR TRIM(`event_id`) = '' THEN 'missing_event_id'
        WHEN `schema_version` IS NULL OR `schema_version` <> '1.0' THEN 'unsupported_schema_version'
        WHEN `event_time` IS NULL THEN 'missing_or_invalid_event_time'
        WHEN `user_id` IS NULL OR `user_id` < 1 THEN 'invalid_user_id'
        WHEN `event_type` NOT IN ('purchase', 'click', 'view') THEN 'unsupported_event_type'
        WHEN `event_type` = 'purchase' AND (`amount` IS NULL OR `amount` < 1) THEN 'invalid_purchase_amount'
        WHEN `event_type` = 'click' AND (
            `page` IS NULL OR TRIM(`page`) = '' OR `element` IS NULL OR TRIM(`element`) = ''
        ) THEN 'invalid_click_fields'
        WHEN `event_type` = 'view' AND (
            `page` IS NULL OR TRIM(`page`) = '' OR `duration_ms` IS NULL OR `duration_ms` < 0
        ) THEN 'invalid_view_fields'
        ELSE 'contract_violation'
    END AS rejection_reason,
    CAST(`proc_time` AS TIMESTAMP_LTZ(3)) AS detected_at
FROM kafka_events_raw
WHERE
    `event_id` IS NULL
    OR TRIM(`event_id`) = ''
    OR `schema_version` IS NULL
    OR `schema_version` <> '1.0'
    OR `event_time` IS NULL
    OR `user_id` IS NULL
    OR `user_id` < 1
    OR `event_type` NOT IN ('purchase', 'click', 'view')
    OR (`event_type` = 'purchase' AND (`amount` IS NULL OR `amount` < 1))
    OR (`event_type` = 'click' AND (
        `page` IS NULL OR TRIM(`page`) = '' OR `element` IS NULL OR TRIM(`element`) = ''
    ))
    OR (`event_type` = 'view' AND (
        `page` IS NULL OR TRIM(`page`) = '' OR `duration_ms` IS NULL OR `duration_ms` < 0
    ));
