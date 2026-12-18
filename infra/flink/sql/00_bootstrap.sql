-- Flink SQL Client session configuration for the streaming pipeline.
SET 'execution.runtime-mode' = 'streaming';
SET 'pipeline.name' = 'streaming-platform-initial-job';
SET 'table.local-time-zone' = 'UTC';
SET 'table.exec.resource.default-parallelism' = '1';
SET 'table.exec.source.idle-timeout' = '10 s';
SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.timeout' = '60 s';
SET 'execution.checkpointing.min-pause' = '2 s';
SET 'execution.checkpointing.max-concurrent-checkpoints' = '1';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'execution.checkpointing.tolerable-failed-checkpoints' = '3';
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '6';
SET 'restart-strategy.fixed-delay.delay' = '5 s';
