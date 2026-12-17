-- Flink SQL Client session configuration for the streaming pipeline.
SET 'execution.runtime-mode' = 'streaming';
SET 'pipeline.name' = 'streaming-platform-initial-job';
SET 'table.local-time-zone' = 'UTC';
SET 'table.exec.resource.default-parallelism' = '1';
SET 'table.exec.source.idle-timeout' = '10 s';
