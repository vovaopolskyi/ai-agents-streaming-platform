# End-to-End Exactly-Once Acceptance Criteria

Per [AGENTS.md](../AGENTS.md) and the platform architecture principles, **end-to-end exactly-once delivery must never be claimed until every criterion below is implemented and verified by automated tests.**

## Required verification gates

| # | Gate | Verification requirement | Current status |
| --- | --- | --- | --- |
| 1 | **Replayable source offsets** | Source offsets stored in durable checkpoint state (`KafkaSource`), independent of `__consumer_offsets` | **Met** (`01_kafka_source.sql`, `tests/test_flink_recovery.py`) |
| 2 | **Checkpointed operator state** | Periodic `EXACTLY_ONCE` barriers, retained externalized checkpoints, shared JM/TM storage (`flink_checkpoints`) | **Met** (`00_bootstrap.sql`, `docker-compose.yml`) |
| 3 | **Transactional or idempotent sinks** | Every production sink commits on checkpoint completion (e.g. Flink `FileSystem` two-phase commit to S3/MinIO, or Kafka `exactly-once` transactions + `read_committed` isolation) | **Not met** (`print` and DLQ sinks are at-least-once; see [SINK_LIMITATIONS.md](SINK_LIMITATIONS.md)) |
| 4 | **Failure-injection recovery** | Automated test kills TaskManager and restarts JobManager mid-stream without losing or duplicating committed sink records | **Partial** (TaskManager failover verified; durable sink reconciliation pending) |
| 5 | **Input/output reconciliation** | Deterministic reconciliation check verifies `kafka_input_count == valid_s3_output_count + dlq_count + expected_late_drops` with zero duplicate `event_id`s | **Not met** (scheduled for Day 9 object-storage landing) |
| 6 | **Checkpoint health alerting** | Failed or stalled checkpoints trigger deterministic alerts (`evaluate_checkpoint_alert`) before silent offset rewind occurs | **Met (rule engine)** (`streaming_platform.flink.checkpoints`) |

## Sign-off evidence required to claim exactly-once

Before updating customer-facing documentation to state end-to-end exactly-once support, a pull request must attach:

1. Passing live Docker failure-injection test showing TaskManager kill + JobManager restore from externalized checkpoint (`execution.savepoint.path`).
2. Passing output reconciliation report over a non-trivial replay (`>= 1,000` events including duplicates, invalid records, and late events) verifying exact unique event counts in durable storage.
3. Passing `pytest -q`, `ruff check .`, `ruff format --check .`, and live `RUN_DOCKER_TESTS=1` recovery suite.
