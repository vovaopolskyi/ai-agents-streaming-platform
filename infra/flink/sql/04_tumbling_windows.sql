-- 1-minute tumbling window metrics sink for Flink SQL transformations.
CREATE TABLE IF NOT EXISTS print_window_metrics_sink (
    `window_start` TIMESTAMP(3),
    `window_end` TIMESTAMP(3),
    `event_count` BIGINT,
    `purchase_count` BIGINT,
    `total_revenue` BIGINT
) WITH (
    'connector' = 'print',
    'print-identifier' = 'window-metrics'
);

INSERT INTO print_window_metrics_sink
SELECT
    window_start,
    window_end,
    COUNT(*) AS event_count,
    COUNT(*) FILTER (WHERE `event_type` = 'purchase') AS purchase_count,
    COALESCE(
        SUM(
            CASE
                WHEN `event_type` = 'purchase' AND `amount` > 0 THEN CAST(`amount` AS BIGINT)
                ELSE 0
            END
        ),
        0
    ) AS total_revenue
FROM TABLE(
    TUMBLE(TABLE kafka_events_raw, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
)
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
  )
GROUP BY window_start, window_end;
