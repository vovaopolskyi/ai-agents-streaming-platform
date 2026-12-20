-- Daily event and revenue summary using a 1-day UTC tumbling window.
CREATE TABLE IF NOT EXISTS print_daily_summary_sink (
    `summary_date` DATE,
    `window_start` TIMESTAMP(3),
    `window_end` TIMESTAMP(3),
    `total_events` BIGINT,
    `purchase_count` BIGINT,
    `click_count` BIGINT,
    `view_count` BIGINT,
    `total_revenue` BIGINT,
    `unique_users` BIGINT
) WITH (
    'connector' = 'print',
    'print-identifier' = 'daily-summary'
);

INSERT INTO print_daily_summary_sink
SELECT
    CAST(window_start AS DATE) AS summary_date,
    window_start,
    window_end,
    COUNT(*) AS total_events,
    COUNT(*) FILTER (WHERE `event_type` = 'purchase') AS purchase_count,
    COUNT(*) FILTER (WHERE `event_type` = 'click') AS click_count,
    COUNT(*) FILTER (WHERE `event_type` = 'view') AS view_count,
    COALESCE(
        SUM(
            CASE
                WHEN `event_type` = 'purchase' AND `amount` > 0 THEN CAST(`amount` AS BIGINT)
                ELSE 0
            END
        ),
        0
    ) AS total_revenue,
    COUNT(DISTINCT `user_id`) AS unique_users
FROM TABLE(
    TUMBLE(TABLE kafka_events_raw, DESCRIPTOR(event_time), INTERVAL '1' DAY)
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
