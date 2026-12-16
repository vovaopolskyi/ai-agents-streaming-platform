# Kafka Broker Listener Configuration

The local single-node KRaft broker in `docker-compose.yml` separates external host traffic, container-to-container traffic, and internal KRaft controller traffic using three named listeners.

## Listener matrix

| Listener name | Protocol | Bound inside container (`KAFKA_LISTENERS`) | Advertised to clients (`KAFKA_ADVERTISED_LISTENERS`) | Used by |
| --- | --- | --- | --- | --- |
| `PLAINTEXT` | `PLAINTEXT` | `0.0.0.0:9092` | `127.0.0.1:9092` | Host Python producers, consumers, and CLI tools |
| `INTERNAL` | `PLAINTEXT` | `0.0.0.0:29092` | `kafka:29092` | Containers on `streaming-network` (`kafka-init`, Apache Flink jobs) |
| `CONTROLLER` | `PLAINTEXT` | `0.0.0.0:9093` | `kafka:9093` (via `KAFKA_CONTROLLER_QUORUM_VOTERS`) | Internal KRaft metadata quorum |

## Why `ADVERTISED_LISTENERS` matters

Kafka clients first connect to the bootstrap address, then receive metadata containing the broker's **advertised listener** address for all subsequent produce/fetch requests:

- If `PLAINTEXT` advertised `kafka:9092`, host Python code running on Windows or Linux would fail DNS resolution for `kafka` unless `/etc/hosts` was edited.
- Binding `127.0.0.1:9092:9092` and advertising `PLAINTEXT://127.0.0.1:9092` avoids both exposing Kafka on public interfaces (`0.0.0.0`) and Windows IPv6 `::1` resolution delays.
- If containers on `streaming-network` connected to `127.0.0.1:9092`, they would hit their own container loopback interface instead of the `kafka` container.

By mapping `PLAINTEXT://127.0.0.1:9092` for host traffic and `INTERNAL://kafka:29092` (`KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL`) for Docker network traffic, both environments work simultaneously without host file edits.
