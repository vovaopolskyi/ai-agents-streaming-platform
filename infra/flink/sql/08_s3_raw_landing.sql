-- S3/MinIO partitioned JSONL sink for validated raw events.
CREATE TABLE IF NOT EXISTS s3_events_raw_sink (
    `event_id` STRING,
    `event_type` STRING,
    `user_id` INT,
    `amount` INT,
    `page` STRING,
    `element` STRING,
    `duration_ms` INT,
    `timestamp` STRING,
    `schema_version` STRING,
    `dt` STRING,
    `hr` STRING
) PARTITIONED BY (`dt`, `hr`) WITH (
    'connector' = 'filesystem',
    'path' = 's3a://streaming-events/raw',
    'format' = 'json',
    'sink.rolling-policy.file-size' = '64MB',
    'sink.rolling-policy.rollover-interval' = '10 s',
    'sink.rolling-policy.inactivity-interval' = '5 s',
    'sink.rolling-policy.check-interval' = '5 s',
    'sink.partition-commit.trigger' = 'process-time',
    'sink.partition-commit.delay' = '0 s',
    'sink.partition-commit.policy.kind' = 'success-file'
);

INSERT INTO s3_events_raw_sink
SELECT
    `event_id`,
    `event_type`,
    `user_id`,
    `amount`,
    `page`,
    `element`,
    `duration_ms`,
    `timestamp`,
    `schema_version`,
    DATE_FORMAT(`event_time`, 'yyyy-MM-dd') AS `dt`,
    DATE_FORMAT(`event_time`, 'HH') AS `hr`
FROM kafka_events_raw
WHERE `event_time` IS NOT NULL
  AND `event_id` IS NOT NULL
  AND TRIM(`event_id`) <> ''
  AND `schema_version` = '1.0'
  AND `user_id` IS NOT NULL
  AND `user_id` >= 1
  AND (
    (`event_type` = 'purchase' AND `amount` IS NOT NULL AND `amount` >= 1)
    OR (
      `event_type` = 'click'
      AND `page` IS NOT NULL
      AND TRIM(`page`) <> ''
      AND `element` IS NOT NULL
      AND TRIM(`element`) <> ''
    )
    OR (
      `event_type` = 'view'
      AND `page` IS NOT NULL
      AND TRIM(`page`) <> ''
      AND `duration_ms` IS NOT NULL
      AND `duration_ms` >= 0
    )
  );
