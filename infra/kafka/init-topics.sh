#!/usr/bin/env sh
set -eu

BOOTSTRAP_SERVER="${KAFKA_INTERNAL_BOOTSTRAP:-kafka:29092}"
PARTITIONS="${KAFKA_TOPIC_PARTITIONS:-3}"
REPLICATION="${KAFKA_REPLICATION_FACTOR:-1}"
DEFAULT_RETENTION_MS="${KAFKA_TOPIC_RETENTION_MS:-604800000}"
DLQ_RETENTION_MS="${KAFKA_DLQ_RETENTION_MS:-1209600000}"

PURCHASE_TOPIC="${KAFKA_TOPIC:-purchases}"
RAW_TOPIC="${KAFKA_RAW_TOPIC:-events.raw}"
DLQ_TOPIC="${KAFKA_DLQ_TOPIC:-events.dlq}"

ensure_topic() {
  topic_name="$1"
  retention_ms="$2"

  /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --create \
    --if-not-exists \
    --topic "${topic_name}" \
    --partitions "${PARTITIONS}" \
    --replication-factor "${REPLICATION}" \
    --config "retention.ms=${retention_ms}"

  /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --alter \
    --entity-type topics \
    --entity-name "${topic_name}" \
    --add-config "retention.ms=${retention_ms}" >/dev/null
}

echo "Initializing Kafka topics against ${BOOTSTRAP_SERVER}..."
ensure_topic "${PURCHASE_TOPIC}" "${DEFAULT_RETENTION_MS}"
ensure_topic "${RAW_TOPIC}" "${DEFAULT_RETENTION_MS}"
ensure_topic "${DLQ_TOPIC}" "${DLQ_RETENTION_MS}"

echo "Current Kafka topics:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP_SERVER}" --list
