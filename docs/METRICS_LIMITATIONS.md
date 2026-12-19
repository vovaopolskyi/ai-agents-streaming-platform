# Metrics and Alerting Limitations

The Day 10 monitoring utilities (`streaming_platform.monitoring`) provide point-in-time observability and deterministic rule checks for the local MVP, with explicit boundaries that must be understood before production deployment.

## 1. On-demand REST/Kafka polling (no time-series storage)

- `metrics-snapshot` queries Flink's JobManager REST API and Kafka broker offsets on demand. There is no Prometheus scraper, Grafana dashboard server, or time-series database retention in the local Compose stack.
- Historical trends exist only if operators pass `--output <path.ndjson>` periodically or integrate an external collector.

## 2. Flink REST backpressure sampling semantics

- `/jobs/<jid>/vertices/<vid>/backpressure` reports Flink's sampled subtask ratios (`ok` / `low` / `high`). Newly started jobs or idle vertices may briefly return `"status": "deprecated"` with empty `subtasks`, causing `max_busy_ratio` and `max_backpressure_ratio` to remain `None` until the first sampling window completes.
- When `default-parallelism = 1` chains `Source -> Sink` into a single Flink vertex, `vertices[*].metrics.read-records` reflects cross-network exchanges (`0` for chained tasks) rather than internal chained record throughput.

## 3. Kafka consumer lag assumptions

- `observe_consumer_lag` reads committed offsets for `--group-id` (`flink-sql-initial` by default). Because Flink's `KafkaSource` restores state from Flink checkpoints rather than Kafka `__consumer_offsets` ([SOURCE_OFFSET_RESTORATION.md](SOURCE_OFFSET_RESTORATION.md)), Kafka-side consumer group commits can lag slightly behind Flink's true checkpointed progress.
- Partitions with no prior Kafka group commit (`OFFSET_INVALID = -1001`) compute lag from `low_watermark` to `high_watermark`.

## 4. Alert delivery and deduplication scope

- `alerts-check` outputs structured JSON alerts to `stdout` and deduplicates repeats locally in memory or via `--state-file`; it does not ship webhooks/PagerDuty/Slack notifications yet.
- Alert actions are strictly read-only observations; automated AI diagnosis and human-approved remediations belong to the upcoming AI Control Plane stages.
