#!/usr/bin/env sh
set -eu

BOOTSTRAP_SERVER="${KAFKA_INTERNAL_BOOTSTRAP:-kafka:29092}"
PARTITIONS="${KAFKA_TOPIC_PARTITIONS:-3}"
REPLICATION="${KAFKA_REPLICATION_FACTOR:-1}"

TOPICS="${KAFKA_TOPIC:-purchases} ${KAFKA_RAW_TOPIC:-events.raw} ${KAFKA_DLQ_TOPIC:-events.dlq}"

echo "Initializing Kafka topics against ${BOOTSTRAP_SERVER}..."
for topic in ${TOPICS}; do
  /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --create \
    --if-not-exists \
    --topic "${topic}" \
    --partitions "${PARTITIONS}" \
    --replication-factor "${REPLICATION}"
done

echo "Current Kafka topics:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP_SERVER}" --list
