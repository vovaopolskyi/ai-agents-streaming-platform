FROM flink:1.20.1-scala_2.12-java17

ARG KAFKA_CONNECTOR_VERSION=3.3.0-1.20

ADD --chown=flink:flink \
  https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar \
  /opt/flink/lib/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar
