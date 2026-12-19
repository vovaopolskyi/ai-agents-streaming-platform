# Late-Event Handling in S3 Raw Landing

Apache Flink handles late events differently in the **raw object storage landing path** ([08_s3_raw_landing.sql](../infra/flink/sql/08_s3_raw_landing.sql)) than in **tumbling window aggregations** ([OUT_OF_ORDER_SEMANTICS.md](OUT_OF_ORDER_SEMANTICS.md)).

## 1. Valid late events are preserved in raw S3 landing

- Tumbling window queries (`04_tumbling_windows.sql`, `06_daily_summary.sql`, `07_per_user_aggregation.sql`) drop events whose `event_time` falls behind the current watermark (`event_time < watermark`).
- In contrast, `08_s3_raw_landing.sql` is a stateless projection (`INSERT INTO s3_events_raw_sink SELECT ... FROM kafka_events_raw`) partitioned by `dt` and `hr` derived from `event_time`. Because there is no window operator dropping late records, a valid late event with a parseable `timestamp` is still written to its historical `raw/dt=YYYY-MM-DD/hr=HH/` partition.

## 2. `_SUCCESS` marker behavior with `process-time` partition commits

`08_s3_raw_landing.sql` uses:

- `'sink.partition-commit.trigger' = 'process-time'`
- `'sink.partition-commit.delay' = '0 s'`
- `'sink.partition-commit.policy.kind' = 'success-file'`

With `process-time` commits, Flink finalizes rolling part files on checkpoint completion even when only one partition receives traffic. However, if a very late event arrives hours later for an earlier `dt=.../hr=...` partition, Flink opens and commits a new part file into that directory and writes `_SUCCESS` again. Downstream batch readers or future Parquet compaction jobs must list all part files under a partition rather than assuming `_SUCCESS` freezes the directory permanently.

## 3. Invalid or missing timestamps

Records where `event_id`, `event_type`, `user_id`, or `event_time` evaluates to `NULL` are excluded from `s3_events_raw_sink` and belong on the invalid-event dead-letter path ([INVALID_EVENT_SIDE_PATH.md](INVALID_EVENT_SIDE_PATH.md)).
