# Kafka Local Startup Troubleshooting

Common issues when starting or resetting the local single-node KRaft Kafka environment in `docker-compose.yml`.

## 1. Windows: Virtual Machine Platform or WSL 2 not enabled

**Symptom:** Docker Desktop refuses to install or start, reporting missing `Virtual Machine Platform` or WSL 2.

**Fix:**
1. Run `wsl --install` in an **Administrator PowerShell**.
2. Reboot Windows.
3. On AMD CPUs, ensure **SVM Mode** (or Intel VT-x on Intel) is enabled in BIOS/UEFI if Docker reports missing hardware virtualization.

## 2. Docker daemon is not running or CLI not on PATH

**Symptom:** `Cannot connect to the Docker daemon` or `docker` not recognized after fresh installation.

**Fix:**
- Launch Docker Desktop and wait until it reports **Engine running**.
- Restart your terminal if `PATH` was updated during installation, or run via `python -m streaming_platform.dev up`, which searches standard Windows Docker Desktop install directories automatically.

## 3. Port `9092` already in use

**Symptom:** `Bind for 0.0.0.0:9092 failed: port is already allocated`.

**Fix:**
- Check if an older Kafka container or local broker is running (`docker ps`, `netstat -ano | findstr 9092` on Windows, or `ss -tulpn | grep 9092` on Linux).
- Stop conflicting containers with `python -m streaming_platform.dev down`.

## 4. `streaming-kafka-init` fails or exits non-zero

**Symptom:** `kafka-init` fails with `/bin/sh: ... not found` or script syntax errors on Windows.

**Fix:**
- Verify `infra/kafka/init-topics.sh` uses LF (`\n`) line endings rather than CRLF (`\r\n`). `.gitattributes` enforces `eol=lf` for `*.sh`.
- Check logs with `docker compose logs kafka-init`.

## 5. Stale `CLUSTER_ID` or corrupted `kafka_data` volume

**Symptom:** Broker crashes on startup with `InconsistentClusterIdException` after editing `CLUSTER_ID` or Kafka config.

**Fix:**
- Remove containers and the persistent volume cleanly:
  ```powershell
  .\.venv\Scripts\python.exe -m streaming_platform.dev clean
  .\.venv\Scripts\python.exe -m streaming_platform.dev up
  ```

## 6. Clients fail to connect after initial bootstrap

**Symptom:** Connection succeeds briefly, then fails trying to connect to `kafka:29092` from the host or `localhost:9092` from a container.

**Fix:**
- Host processes must use `localhost:9092` (`PLAINTEXT` listener).
- Containers on `streaming-network` must use `kafka:29092` (`INTERNAL` listener). See [KAFKA_LISTENERS.md](KAFKA_LISTENERS.md).
