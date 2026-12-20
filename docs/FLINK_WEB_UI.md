# Apache Flink Web UI Guide

When the local Docker Compose stack is running, the Flink JobManager Web UI and REST API are exposed locally at `http://127.0.0.1:8081` (configured via `FLINK_REST_URL`).

## Starting and checking the cluster

```powershell
.\.venv\Scripts\python.exe -m streaming_platform.dev up
.\.venv\Scripts\python.exe -m streaming_platform.dev flink-health
.\.venv\Scripts\python.exe -m streaming_platform.dev replay
.\.venv\Scripts\python.exe -m streaming_platform.dev flink-submit
```

`flink-submit` is idempotent: if `FLINK_JOB_NAME` (default `streaming-platform-initial-job`) is already `RUNNING`, repeated runs skip duplicate submission unless `FLINK_REPLACE_RUNNING=1` is set inside the container. Set a distinct `FLINK_JOB_NAME` when running additional jobs (such as `08_s3_raw_landing.sql` or `05_invalid_events_dlq.sql`) alongside the default job.

Then open **http://127.0.0.1:8081** in your browser.

## Key sections in the Flink Web UI

1. **Overview:**
   - Displays registered **TaskManagers** (`1`), **Total Task Slots** (`2`), **Available Task Slots**, and counts of **Running / Finished / Canceled / Failed Jobs**.
   - Backed by the REST endpoint `GET http://localhost:8081/overview`.
2. **Running Jobs:**
   - Click `streaming-platform-initial-job` to inspect the **Job Graph** (`Source: kafka_events_raw` → `Sink: print_events_sink`), **Records Received / Sent**, and per-operator **BackPressure** / **Busy** / **Idle** percentages.
   - Check the **Exceptions** tab if a job restarts or fails due to malformed JSON (`json.ignore-parse-errors = false`) or Kafka connectivity issues.
3. **Task Managers → Stdout:**
   - Select the active TaskManager and open its **Stdout** tab (or run `docker compose logs flink-taskmanager`) to view rows emitted by `print_events_sink`:
     ```text
     events-raw> +I[11111111-1111-4111-8111-111111111111, purchase, 42, 199, null, null, null, 2026-12-01T10:15:30+00:00, 1.0]
     ```
4. **Checkpoints & Recovery:**
   - Periodic `10 s` `EXACTLY_ONCE` checkpoints (`RETAIN_ON_CANCELLATION`) are stored on the shared `flink_checkpoints` volume (`/opt/flink/checkpoints/checkpoints`) and visible under the job's **Checkpoints** tab (`/jobs/<jid>/checkpoints`).
   - Use `python -m streaming_platform.dev flink-recovery` to inspect retained externalized checkpoints or restore a job with `--action restore --sql-files ... --confirm-restore`.
