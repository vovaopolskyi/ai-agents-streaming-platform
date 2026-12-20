# Kafka, Flink, and MinIO Local Startup Troubleshooting

Common issues when starting or resetting the local Docker Compose stack in `docker-compose.yml`.

## 1. Windows: Virtual Machine Platform or WSL 2 not enabled

**Symptom:** Docker Desktop refuses to install or start, reporting missing `Virtual Machine Platform` or WSL 2.

**Fix:**
1. Run `wsl --install` in an **Administrator PowerShell**.
2. Reboot Windows.
3. On AMD CPUs, ensure **SVM Mode** (or Intel VT-x on Intel) is enabled in BIOS/UEFI if Docker reports missing hardware virtualization.

## 2. Docker daemon is not running or CLI not on PATH

**Symptom:** `Cannot connect to the Docker daemon` or `docker` not recognized after fresh installation, or `docker-credential-desktop` not found during `docker build`.

**Fix:**
- Launch Docker Desktop and wait until it reports **Engine running**.
- Run commands via `.\.venv\Scripts\python.exe -m streaming_platform.dev <cmd>`, which locates `docker.exe` and prepends its directory to `PATH` automatically.

## 3. Ports `9092` (Kafka), `8081` (Flink REST), or `9000`/`9001` (MinIO) already in use

**Symptom:** `Bind for 127.0.0.1:9092 failed`, `127.0.0.1:8081`, or `127.0.0.1:9000` failed: port is already allocated.

**Fix:**
- Check active listeners (`netstat -ano | findstr "9092 8081 9000 9001"` on Windows, or `ss -tulpn | grep -E "9092|8081|9000|9001"` on Linux).
- Stop existing stack containers with `python -m streaming_platform.dev down`, or override `KAFKA_PORT` / `FLINK_REST_PORT` / `MINIO_PORT` / `MINIO_CONSOLE_PORT` in `.env` or your environment.

## 4. `kafka-init` fails or `topics-init` returns an error

**Symptom:** `kafka-init` fails with `/bin/sh: ... not found` on Windows, or topics are missing.

**Fix:**
- Verify `infra/kafka/init-topics.sh` uses LF (`\n`) line endings rather than CRLF (`\r\n`). `.gitattributes` enforces `eol=lf` for `*.sh` and `*.sql`.
- Re-run topic initialization via the `kafka-init` service: `python -m streaming_platform.dev topics-init` (or `docker compose logs kafka-init`).

## 5. Stale `CLUSTER_ID` or corrupted `kafka_data` volume

**Symptom:** Broker crashes on startup with `InconsistentClusterIdException` after editing `CLUSTER_ID` or Kafka config.

**Fix:**
- Remove containers and the persistent volume cleanly:
  ```powershell
  .\.venv\Scripts\python.exe -m streaming_platform.dev clean
  .\.venv\Scripts\python.exe -m streaming_platform.dev up
  ```

## 6. Clients fail to connect after initial bootstrap or hit IPv6 timeouts

**Symptom:** Connection succeeds briefly, then fails trying to connect to `kafka:29092` from the host or `localhost:9092` from a container, or times out resolving `localhost` to IPv6 `::1`.

**Fix:**
- Host processes should connect to `127.0.0.1:9092` (`PLAINTEXT` listener bound to IPv4 `127.0.0.1`).
- Containers on `streaming-network` must use `kafka:29092` (`INTERNAL` listener). See [KAFKA_LISTENERS.md](KAFKA_LISTENERS.md).

## 7. Flink memory pressure on laptops

**Symptom:** `flink-jobmanager` or `flink-taskmanager` is OOM-killed (`Exit 137`).

**Fix:**
- `docker-compose.yml` caps `jobmanager.memory.process.size: 1024m` and `taskmanager.memory.process.size: 1024m`. Ensure Docker Desktop / WSL 2 has at least 4 GB of RAM allocated.

## 8. MinIO bucket missing or Flink checkpoint permission errors

**Symptom:** Flink `08_s3_raw_landing.sql` fails with `NoSuchBucket`, or checkpoints fail with `Permission denied` on `/opt/flink/checkpoints`.

**Fix:**
- Re-run bucket initialization via `python -m streaming_platform.dev buckets-init` (checks `minio-init` using `S3_BUCKET`).
- Rebuild the custom Flink image (`docker compose build flink-jobmanager`) and recreate volumes (`python -m streaming_platform.dev clean` followed by `up`) so `/opt/flink/checkpoints` inherits `flink:flink` ownership from `infra/flink/Dockerfile`.
