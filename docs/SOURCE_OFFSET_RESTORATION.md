# Kafka Source Offset Restoration in Apache Flink

Apache Flink's Kafka SQL connector (`kafka_events_raw` in [01_kafka_source.sql](../infra/flink/sql/01_kafka_source.sql)) does **not** rely on Kafka's `__consumer_offsets` topic for fault-tolerant recovery. Instead, Flink checkpoints partition offsets together with operator state inside Flink's checkpoint storage.

## How offsets are stored and restored

1. **Checkpoint barrier alignment:** Every 10 seconds ([00_bootstrap.sql](../infra/flink/sql/00_bootstrap.sql)), the JobManager injects checkpoint barriers into the `KafkaSource` subtasks (`execution.checkpointing.mode = 'EXACTLY_ONCE'`).
2. **Split state snapshot:** Each source subtask records its active `TopicPartition` assignments (`events.raw-0`, `events.raw-1`, `events.raw-2`) and the next unread Kafka offset into the shared checkpoint directory (`file:///opt/flink/checkpoints/checkpoints` on the `flink_checkpoints` Docker volume).
3. **Why `scan.startup.mode = 'earliest-offset'` does not rewind on recovery:**
   - `scan.startup.mode = 'earliest-offset'` applies **only** when starting a job with empty state (no checkpoint or savepoint).
   - During automatic failover (TaskManager crash or restart), Flink restores operator state and Kafka split offsets from the latest completed checkpoint and resumes immediately after the last checkpointed offset.
   - During manual recovery after cancellation or full cluster restart, passing `SET 'execution.savepoint.path' = 'file:///opt/flink/checkpoints/checkpoints/<job-id>/chk-<n>';` restores both window state and Kafka partition offsets from that externalized checkpoint.

## Shared storage requirement

In [docker-compose.yml](../docker-compose.yml), both `flink-jobmanager` and `flink-taskmanager` mount the same `flink_checkpoints` volume at `/opt/flink/checkpoints`, owned by `flink:flink`. Because TaskManager containers may be replaced (`--force-recreate`) during recovery, storing checkpoints only inside an ephemeral container filesystem would lose checkpoint data and prevent offset restoration.

## Kafka consumer-group commits vs Flink checkpoints

`KafkaSource` may still periodically commit offsets back to Kafka (`properties.group.id = 'flink-sql-initial'`) for external lag monitoring tools (`kafka-consumer-groups.sh`), but Flink never reads `__consumer_offsets` back for checkpointed recovery.
