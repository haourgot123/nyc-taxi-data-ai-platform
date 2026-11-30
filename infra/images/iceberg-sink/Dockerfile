# Kafka Connect worker for the lakehouse: Kafka CDC topics -> Iceberg Bronze
# (Apache Iceberg sink plugin). The Confluent base ships the Avro converter used to
# decode the Debezium messages through Schema Registry.

ARG CONFLUENT_VERSION=7.9.11

# ---------- build: Iceberg Kafka Connect runtime ----------
FROM eclipse-temurin:17-jdk AS iceberg
ARG ICEBERG_VERSION=1.10.1

# gradlew downloads its wrapper jar with curl; the build needs a real git checkout
# (it derives the version and git properties from the tag)
RUN apt-get update && apt-get install -y --no-install-recommends curl git \
    && rm -rf /var/lib/apt/lists/*

# Apache Iceberg does not publish the connector runtime on Maven Central,
# so it is built from the release source tag
RUN git clone --depth 1 --branch "apache-iceberg-${ICEBERG_VERSION}" \
      https://github.com/apache/iceberg.git /src
WORKDIR /src
# A shallow clone makes the build guess a SNAPSHOT version; version.txt pins the real one
RUN echo "${ICEBERG_VERSION}" > version.txt

# Empty Spark/Flink version lists skip those modules; installDist writes an
# unpacked plugin (manifest.json + lib/) without the Hive metastore client
RUN ./gradlew --no-daemon \
      -DsparkVersions= -DflinkVersions= -DkafkaVersions=3 \
      -x test -x integrationTest \
      :iceberg-kafka-connect:iceberg-kafka-connect-runtime:installDist

# ---------- runtime: Confluent Kafka Connect ----------
FROM confluentinc/cp-kafka-connect:${CONFLUENT_VERSION}

# Prometheus JMX exporter agent (enabled through KAFKA_OPTS in compose, with the rules
# in infra/configs/prometheus/jmx/kafka-connect.yml)
ARG JMX_EXPORTER_VERSION=1.7.0
ARG JMX_EXPORTER_SHA256=0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9
# 755, not 644: --chmod also applies to the created /opt/jmx-exporter directory, which
# needs the execute bit for the non-root Connect user to reach the jar
ADD --chmod=755 --checksum=sha256:${JMX_EXPORTER_SHA256} \
    https://github.com/prometheus/jmx_exporter/releases/download/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar \
    /opt/jmx-exporter/jmx_prometheus_javaagent.jar

COPY --from=iceberg /src/kafka-connect/kafka-connect-runtime/build/install/iceberg-kafka-connect-runtime \
     /usr/share/confluent-hub-components/iceberg-kafka-connect
