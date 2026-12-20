# Metrics Dashboard and CLI Walkthrough

Observability in the local MVP combines the **Apache Flink Web UI** (`http://127.0.0.1:8081`) with structured read-only CLI tools in `streaming_platform.monitoring`.

## 1. Web UI views (Flink JobManager + MinIO Console)

- **Flink Overview (`http://127.0.0.1:8081/#/overview`):** Shows registered TaskManagers, free/total slots, and job counts (`/overview`).
- **Running Job Graph & BackPressure:** Open `streaming-platform-initial-job` -> select any vertex -> **BackPressure** tab (`ok` / `low` / `high` plus `busyRatio` and `idleRatio`) and **Exceptions** tab (`/jobs/<jid>/exceptions`).
- **Checkpoints Tab:** Shows total, completed, failed, and restored checkpoint counts, latest duration, and externalized path (`/jobs/<jid>/checkpoints`).
- **MinIO Console (`http://127.0.0.1:9001`):** Browse landed objects under `streaming-events/raw/dt=YYYY-MM-DD/hr=HH/`.

## 2. Capturing a structured JSON snapshot

Collect Flink cluster overview, job health, checkpoint timing, backpressure, and Kafka consumer-group lag into one JSON object:

```powershell
.\.venv\Scripts\python.exe -m streaming_platform.dev metrics-snapshot
```

Append periodic snapshots to an NDJSON log or query Flink only:

```powershell
.\.venv\Scripts\python.exe -m streaming_platform.monitoring.snapshot --output data/metrics_history.ndjson
.\.venv\Scripts\python.exe -m streaming_platform.monitoring.snapshot --skip-kafka
```

## 3. Evaluating rule-based alerts with deduplication

Run all rules (`job.failed`, `job.unhealthy_state`, `cluster.no_taskmanagers`, `job.exception_burst`, `checkpoint.health`, `latency.kafka_lag`, `latency.flink_backpressure`):

```powershell
.\.venv\Scripts\python.exe -m streaming_platform.dev alerts-check
.\.venv\Scripts\python.exe -m streaming_platform.monitoring.alerts --state-file data/alert_state.json --cooldown-s 300 --fail-on-alert
```

When an active alert recurs inside `--cooldown-s` at the same severity, it appears under `"suppressed"` instead of `"emitted"`. Severity escalation (`warning` -> `critical`) or prior resolution bypasses the cooldown immediately.
