-- Flink SQL Client session configuration for the initial streaming job.
SET 'execution.runtime-mode' = 'streaming';
SET 'pipeline.name' = 'streaming-platform-initial-job';
SET 'table.exec.resource.default-parallelism' = '1';
