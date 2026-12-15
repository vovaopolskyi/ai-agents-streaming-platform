-- Print sink table for inspecting ingested streaming events in TaskManager stdout.
CREATE TABLE IF NOT EXISTS print_events_sink (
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
    'connector' = 'print',
    'print-identifier' = 'events-raw'
);
