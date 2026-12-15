-- Stream validated raw Kafka JSON events directly into the print sink.
INSERT INTO print_events_sink
SELECT
    `event_id`,
    `event_type`,
    `user_id`,
    `amount`,
    `page`,
    `element`,
    `duration_ms`,
    `timestamp`,
    `schema_version`
FROM kafka_events_raw;
