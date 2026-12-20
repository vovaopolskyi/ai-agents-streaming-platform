# Local Network Topology

This diagram shows how host applications and containers communicate across the `streaming-network` Docker bridge network. Host ports are bound strictly to `127.0.0.1` so Kafka, MinIO, and the unauthenticated Flink REST API are never exposed on public network interfaces.

## Topology diagram

```mermaid
flowchart LR
    Host["Host Machine (Python CLI / Browser)<br/>127.0.0.1:9092, :8081, :9000, :9001"] -->|PLAINTEXT://127.0.0.1:9092| Kafka["kafka<br/>Apache Kafka 3.9.0 (KRaft)<br/>9092 / 29092 / 9093"]
    Host -->|HTTP 127.0.0.1:8081| JM["flink-jobmanager<br/>Apache Flink 1.20.1 (1024m)<br/>REST UI :8081"]
    Host -->|HTTP S3 127.0.0.1:9000 / Console :9001| MinIO["minio<br/>MinIO S3 Storage<br/>9000 / 9001"]
    Init["kafka-init<br/>init-topics.sh"] -->|INTERNAL://kafka:29092| Kafka
    MinioInit["minio-init<br/>init-buckets.sh"] -->|http://minio:9000| MinIO
    TM["flink-taskmanager<br/>2 task slots (1024m)"] -->|INTERNAL://kafka:29092| Kafka
    TM -->|s3a://streaming-events/raw| MinIO
    TM <-->|Flink RPC| JM
    Kafka --- Volume["kafka_data volume<br/>/var/lib/kafka/data"]
    MinIO --- MinioVol["minio_data volume<br/>/data"]
    JM --- ChkVol["flink_checkpoints volume<br/>/opt/flink/checkpoints"]
    TM --- ChkVol
```

```text
+-------------------------------------------------+
| Host OS (Windows / Linux / macOS)               |
|  - Python CLI / Producer: 127.0.0.1:9092        |
|  - Flink Web UI / REST:   127.0.0.1:8081        |
|  - MinIO S3 / Console:    127.0.0.1:9000 / 9001 |
+-------------------------+-----------------------+
                          |
                          | (127.0.0.1 loopback bindings only)
                          v
+-------------------------------------------------------------------+
| Docker Bridge Network: streaming-network (isolated per compose)   |
|                                                                   |
|  +-----------------------+     kafka:29092 (INTERNAL)             |
|  | kafka (KRaft 3.9.0)   |<------------------------------------+  |
|  | - 9092 / 29092 / 9093 |                                     |  |
|  +-----------+-----------+     +----------------------------+  |  |
|              v                 | kafka-init / minio-init    |--+  |
|     [volume: kafka_data]       +----------------------------+  |  |
|                                                                |  |
|  +-----------------------+     +----------------------------+  |  |
|  | minio (:9000 / :9001) |<----| flink-jobmanager (:8081)   |  |  |
|  +-----------+-----------+ s3a | flink-taskmanager (2 slots)|--+  |
|              v                 +--------------+-------------+     |
|     [volume: minio_data]                      v                   |
|                                [volume: flink_checkpoints]        |
+-------------------------------------------------------------------+
```

## Ports and endpoints

- **Host to Kafka:** `127.0.0.1:9092` (override port via `KAFKA_PORT`; `KAFKA_BOOTSTRAP_SERVERS`)
- **Host to Flink Web UI / REST API:** `127.0.0.1:8081` (override port via `FLINK_REST_PORT`; `FLINK_REST_URL`)
- **Host to MinIO S3 API / Web Console:** `127.0.0.1:9000` / `127.0.0.1:9001` (`MINIO_PORT`, `MINIO_CONSOLE_PORT`, `S3_ENDPOINT_URL`)
- **Container to Kafka / MinIO:** `kafka:29092` (`INTERNAL`) and `http://minio:9000` (S3 path-style)
- **KRaft controller quorum:** `kafka:9093` (internal controller communication only; not published to the host)
