# Out-of-Order Event-Time Semantics

Apache Flink processes streams based on **event time** (`event_time`, extracted from each payload's UTC `timestamp`) rather than wall-clock arrival time (`proc_time`). This ensures historical replays and network jitter produce consistent window aggregations.

## Watermark strategy

In [01_kafka_source.sql](../infra/flink/sql/01_kafka_source.sql), the source table defines a bounded-out-of-orderness watermark:

```sql
WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
```

- **Allowed out-of-orderness (`5s`):** If the highest observed `event_time` on a partition is `10:00:58`, the watermark stands at `10:00:53`. An event stamped `10:00:54` arriving afterward is still on time (`10:00:54 >= 10:00:53`) and included in the `[10:00:00, 10:01:00)` window.
- **Window closure:** Once the watermark advances past `10:01:00` (e.g. an event at `10:01:06` pushes the watermark to `10:01:01`), Flink closes the `[10:00:00, 10:01:00)` tumbling window and emits its aggregate result.
- **Late events (`event_time < watermark`):** Events arriving after their window has closed (such as `10:00:40` arriving when the watermark is `10:01:01`, modeled in `tests/fixtures/late_events.json`) are dropped from Flink SQL window aggregations.

## Idle Kafka partitions (`table.exec.source.idle-timeout`)

Because `events.raw` has `3` partitions and `kafka_events_raw` computes a single minimum watermark across all active source splits, a low-traffic or idle partition would freeze the global watermark indefinitely. [00_bootstrap.sql](../infra/flink/sql/00_bootstrap.sql) sets:

```sql
SET 'table.exec.source.idle-timeout' = '10 s';
```

After 10 seconds without new records on an idle partition, Flink marks it temporarily idle so active partitions continue advancing the watermark.

## Missing or unparseable `timestamp`

`event_time` uses `TRY_CAST(...)` so missing, blank, or malformed `timestamp` strings evaluate to `NULL` instead of crashing the job. Window queries filter `WHERE event_time IS NOT NULL`, while [05_invalid_events_dlq.sql](../infra/flink/sql/05_invalid_events_dlq.sql) routes `event_time IS NULL` records to `events.dlq` stamped with `proc_time`.
