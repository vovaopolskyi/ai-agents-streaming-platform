-- 1-minute tumbling window metrics sink for Flink SQL transformations.
CREATE TABLE IF NOT EXISTS print_window_metrics_sink (
    `window_start` TIMESTAMP(3),
    `window_end` TIMESTAMP(3),
    `event_count` BIGINT,
    `purchase_count` BIGINT
) WITH (
    'connector' = 'print',
    'print-identifier' = 'window-metrics'
);

INSERT INTO print_window_metrics_sink
SELECT
    window_start,
    window_end,
    COUNT(*) AS event_count,
    COUNT(*) FILTER (WHERE `event_type` = 'purchase') AS purchase_count
FROM TABLE(
    TUMBLE(TABLE kafka_events_raw, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
)
WHERE `event_time` IS NOT NULL
GROUP BY window_start, window_end;
