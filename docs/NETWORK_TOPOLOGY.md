# Local Network Topology

This diagram shows how host applications and containers communicate across the `streaming-network` Docker bridge network. Host ports are bound strictly to `127.0.0.1` so Kafka and the unauthenticated Flink REST API are never exposed on public network interfaces.

## Topology diagram

```mermaid
flowchart LR
    Host["Host Machine (Python CLI / Browser)<br/>127.0.0.1:9092 & 127.0.0.1:8081"] -->|PLAINTEXT://127.0.0.1:9092| Kafka["kafka<br/>Apache Kafka 3.9.0 (KRaft)<br/>9092 / 29092 / 9093"]
    Host -->|HTTP 127.0.0.1:8081| JM["flink-jobmanager<br/>Apache Flink 1.20.1 (1024m)<br/>REST UI :8081"]
    Init["kafka-init<br/>init-topics.sh"] -->|INTERNAL://kafka:29092| Kafka
    TM["flink-taskmanager<br/>2 task slots (1024m)"] -->|INTERNAL://kafka:29092| Kafka
    TM <-->|Flink RPC| JM
    Kafka --- Volume["kafka_data volume<br/>/var/lib/kafka/data"]
```

```text
+------------------------------------------+
| Host OS (Windows / Linux / macOS)        |
|  - Python CLI / Producer: 127.0.0.1:9092 |
|  - Flink Web UI / Health: 127.0.0.1:8081 |
+--------------------+---------------------+
                     |
                     | (127.0.0.1:9092 / 127.0.0.1:8081 only)
                     v
+-------------------------------------------------------------------+
| Docker Bridge Network: streaming-network (isolated per compose)   |
|                                                                   |
|  +-----------------------+     kafka:29092 (INTERNAL)             |
|  | kafka (KRaft 3.9.0)   |<------------------------------------+  |
|  | - 9092:  PLAINTEXT    |                                     |  |
|  | - 29092: INTERNAL     |     +----------------------------+  |  |
|  | - 9093:  CONTROLLER   |     | kafka-init (init-topics)   |--+  |
|  +-----------+-----------+     +----------------------------+  |  |
|              |                                                 |  |
|              v                 +----------------------------+  |  |
|     [volume: kafka_data]       | flink-jobmanager (:8081)   |  |  |
|     /var/lib/kafka/data        | flink-taskmanager (2 slots)|--+  |
|                                +----------------------------+     |
+-------------------------------------------------------------------+
```

## Ports and endpoints

- **Host to Kafka:** `127.0.0.1:9092` (override port via `KAFKA_PORT`; `KAFKA_BOOTSTRAP_SERVERS`)
- **Host to Flink Web UI / REST API:** `127.0.0.1:8081` (override port via `FLINK_REST_PORT`; `FLINK_REST_URL`)
- **Container to Kafka:** `kafka:29092` (internal listener on `streaming-network`)
- **KRaft controller quorum:** `kafka:9093` (internal controller communication only; not published to the host)
