# Local Network Topology

This diagram shows how host applications and containers communicate across the `streaming-network` Docker bridge network.

## Topology diagram

```mermaid
flowchart LR
    Host["Host Machine (Python CLI / Tests)<br/>localhost:9092"] -->|PLAINTEXT://localhost:9092| Kafka["streaming-kafka<br/>Apache Kafka 3.9.0 (KRaft)<br/>9092 / 29092 / 9093"]
    Init["streaming-kafka-init<br/>init-topics.sh"] -->|INTERNAL://kafka:29092| Kafka
    Flink["Future Apache Flink<br/>(streaming-network)"] -.->|INTERNAL://kafka:29092| Kafka
    Kafka --- Volume["kafka_data volume<br/>/var/lib/kafka/data"]
```

```text
+-----------------------------------+
| Host OS (Windows / Linux / macOS) |
|  Python CLI / Producer / Tests    |
+-----------------+-----------------+
                  |
                  | localhost:9092 (PLAINTEXT)
                  v
+-------------------------------------------------------------+
| Docker Bridge Network: streaming-network                    |
|                                                             |
|  +-----------------------+     kafka:29092 (INTERNAL)       |
|  | streaming-kafka       |<------------------------------+  |
|  | Apache Kafka 3.9.0    |                               |  |
|  | - 9092:  PLAINTEXT    |     +-----------------------+ |  |
|  | - 29092: INTERNAL     |     | streaming-kafka-init  |-+  |
|  | - 9093:  CONTROLLER   |     | init-topics.sh        |    |
|  +-----------+-----------+     +-----------------------+    |
|              |                                              |
|              v                 +-----------------------+    |
|     [volume: kafka_data]       | Future Flink / MinIO  |    |
|     /var/lib/kafka/data        | (kafka:29092)         |    |
|                                +-----------------------+    |
+-------------------------------------------------------------+
```

## Ports and endpoints

- **Host to Kafka:** `localhost:9092` (configured via `KAFKA_BOOTSTRAP_SERVERS`)
- **Container to Kafka:** `kafka:29092` (internal listener on `streaming-network`)
- **KRaft controller quorum:** `kafka:9093` (internal controller communication only; not published to the host)
