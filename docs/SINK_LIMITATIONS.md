# Current Sink Limitations

Although [00_bootstrap.sql](../infra/flink/sql/00_bootstrap.sql) enables Flink's internal checkpointing mode (`execution.checkpointing.mode = 'EXACTLY_ONCE'`), the current pipeline **does not** provide end-to-end exactly-once delivery.

## Why internal checkpointing is not end-to-end exactly-once

End-to-end exactly-once requires all three stages to participate in checkpoint coordination:

1. **Replayable source offsets:** `kafka_events_raw` ([01_kafka_source.sql](../infra/flink/sql/01_kafka_source.sql)) satisfies this requirement by checkpointing Kafka partition offsets in `file:///opt/flink/checkpoints/checkpoints`.
2. **Checkpointed operator state:** Flink's HashMap state backend snapshots window and operator state on every 10-second checkpoint barrier.
3. **Transactional or idempotent sink (not yet implemented):** Current sinks emit directly without two-phase commit (`2PC`) or transactional rollback.

## Current sink limitations

- **`print` connector (`print_events_sink`):** Defined in [02_print_sink.sql](../infra/flink/sql/02_print_sink.sql) and used by `03_source_to_sink.sql`, `04_tumbling_windows.sql`, `06_daily_summary.sql`, and `07_per_user_aggregation.sql`. It writes to TaskManager standard output only:
  - **At-least-once duplicates on failover:** Any records emitted after the last completed checkpoint `chk-N` and before a TaskManager failure will be emitted again after Flink rewinds source offsets to `chk-N`.
  - **Ephemeral output:** Standard output is not durable storage and is discarded if the TaskManager container is recreated.
  - **No reconciliation:** Output counts cannot be reconciled reliably from container logs alone at scale.
- **Dead-letter Kafka sink (`kafka_events_dlq`):** [05_invalid_events_dlq.sql](../infra/flink/sql/05_invalid_events_dlq.sql) does not configure `sink.delivery-guarantee = 'exactly-once'` or `sink.transactional-id-prefix`, so DLQ writes are **at-least-once** across restarts.
- **Object storage landing pending:** Durable S3/MinIO landing with checkpoint-committed files (`FileSystem` / Iceberg / rolling file committers) is scheduled for the next milestone.
