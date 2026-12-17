# Invalid Event Side-Path Plan (Dead-Letter Routing)

In accordance with [ADR 002](ADR_002_ERROR_HANDLING.md), malformed or contract-violating records must never be silently dropped or allowed to corrupt aggregate metrics.

## Two-tier routing design

```text
events.raw (Kafka)
   ├── Valid JSON + Valid v1.0 contract + Valid event_time
   │      └──> Windowed aggregations & S3 landing
   ├── Valid JSON + Contract violation / Missing event_time
   │      └──> Flink SQL side-path (05_invalid_events_dlq.sql) ──> events.dlq (14d retention)
   └── Corrupt / Non-JSON bytes
          └──> Upstream Python validator (on_invalid_message) or future DataStream OutputTag ──> events.dlq
```

### Tier 1: Valid JSON violating the event contract
Handled directly in [05_invalid_events_dlq.sql](../infra/flink/sql/05_invalid_events_dlq.sql):
- Captures missing `event_id`, unsupported `schema_version`, unparseable or missing `event_time` (`event_time IS NULL`), invalid `user_id < 1`, unknown `event_type`, invalid `purchase.amount < 1`, blank `click` fields, or negative `view.duration_ms`.
- Emits the record to Kafka topic `events.dlq` (`14`-day retention) tagged with `rejection_reason` and `detected_at`.

### Tier 2: Unparseable non-JSON payloads
Because `01_kafka_source.sql` sets `'json.ignore-parse-errors' = 'false'`, syntactically broken JSON (e.g. truncated bytes) throws inside Flink's JSON format deserializer before SQL `WHERE` predicates run.
- **Current safeguard:** Python producers and `replay.py` validate payloads with `parse_event()` before publishing, and `KafkaEventConsumer` exposes `on_invalid_message` for DLQ routing.
- **Planned upgrade:** When untrusted external producers write directly to `events.raw`, introduce a Flink DataStream `ProcessFunction` with a side-output `OutputTag` (or `json.ignore-parse-errors` with raw-byte fallback) so corrupt bytes also route to `events.dlq` without restarting the job.
