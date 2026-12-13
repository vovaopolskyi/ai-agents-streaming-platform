# Kafka Topic Naming Conventions

Consistent topic names make routing, ACLs, retention policies, and AI agent diagnostics predictable across environments.

## Initial local topics

| Topic | Env variable | Partitions | Retention (`retention.ms`) | Purpose |
| --- | --- | --- | --- | --- |
| `purchases` | `KAFKA_TOPIC` | `3` | `604800000` (7 days) | Default synthetic purchase stream for early smoke tests |
| `events.raw` | `KAFKA_RAW_TOPIC` | `3` | `604800000` (7 days) | Mixed incoming event stream (`purchase`, `click`, `view`) |
| `events.dlq` | `KAFKA_DLQ_TOPIC` | `3` | `1209600000` (14 days) | Dead-letter topic for malformed or schema-invalid events |

## Naming pattern

Use lowercase dot-separated segments for pipeline stages:

```text
<domain>.<stage>
```

Examples:
- `events.raw` — unvalidated incoming events from producers
- `events.validated` — schema-checked events ready for Flink aggregations
- `events.dlq` — rejected events preserved longer for troubleshooting

## Rules and Kafka metric-name caveat

1. **Avoid mixing `.` and `_` in topic names:** Kafka normalizes both `.` and `_` to `_` in JMX/broker metric names and warns about metric collisions (e.g. `events.raw` vs `events_raw`). Stick exclusively to dots (`.`) as segment separators for multi-part topic names.
2. **Keep partition keys consistent:** Use `user_id` as the Kafka record key where per-user ordering matters for stateful Flink aggregations.
3. **Differentiate retention by purpose:** Operational streams retain 7 days locally (`KAFKA_TOPIC_RETENTION_MS`), while dead-letter topics retain 14 days (`KAFKA_DLQ_RETENTION_MS`) so failures can be inspected and replayed.
4. **Cap local disk growth:** Local broker defaults enforce `KAFKA_LOG_RETENTION_BYTES=1073741824` (1 GiB) to protect developer machines.
