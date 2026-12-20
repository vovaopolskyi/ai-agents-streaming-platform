-- Per-user 1-minute tumbling window purchase count and revenue summary.
CREATE TABLE IF NOT EXISTS print_per_user_summary_sink (
    `window_start` TIMESTAMP(3),
    `window_end` TIMESTAMP(3),
    `user_id` INT,
    `purchase_count` BIGINT,
    `total_revenue` BIGINT
) WITH (
    'connector' = 'print',
    'print-identifier' = 'per-user-summary'
);

INSERT INTO print_per_user_summary_sink
SELECT
    window_start,
    window_end,
    `user_id`,
    COUNT(*) AS purchase_count,
    COALESCE(SUM(CAST(`amount` AS BIGINT)), 0) AS total_revenue
FROM TABLE(
    TUMBLE(TABLE kafka_events_raw, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
)
WHERE `event_type` = 'purchase'
  AND `event_time` IS NOT NULL
  AND `event_id` IS NOT NULL
  AND TRIM(`event_id`) <> ''
  AND `schema_version` = '1.0'
  AND `user_id` IS NOT NULL
  AND `user_id` >= 1
  AND `amount` > 0
GROUP BY window_start, window_end, `user_id`;
