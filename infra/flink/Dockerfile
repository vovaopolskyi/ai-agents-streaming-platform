FROM flink:1.20.1-scala_2.12-java17

ARG KAFKA_CONNECTOR_VERSION=3.3.0-1.20
ARG KAFKA_CONNECTOR_SHA256=1086f3eee73d727e234860fcd03adafc0d76f2fc70a25d39c36427693fff749d

ADD --chown=flink:flink \
  https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar \
  /opt/flink/lib/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar

RUN echo "${KAFKA_CONNECTOR_SHA256}  /opt/flink/lib/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar" | sha256sum -c - \
  && mkdir -p /opt/flink/checkpoints/checkpoints /opt/flink/checkpoints/savepoints /opt/flink/plugins/s3-fs-hadoop \
  && cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/ \
  && chown -R flink:flink /opt/flink/checkpoints /opt/flink/plugins/s3-fs-hadoop
