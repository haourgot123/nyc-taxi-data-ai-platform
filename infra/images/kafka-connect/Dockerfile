# Kafka Connect worker image shared by both Connect clusters:
#   - debezium:     Postgres CDC source (Debezium connector plugin)
#   - iceberg-sink: Kafka -> Iceberg Bronze (Apache Iceberg sink plugin)
# The Confluent base ships the Avro converter (Schema Registry), which the Debezium
# images stopped bundling in 2.0. Each worker loads both plugins but runs only its own.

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

# ---------- fetch: Debezium Postgres connector plugin ----------
FROM eclipse-temurin:17-jdk AS debezium
ARG DEBEZIUM_VERSION=2.7.3.Final
ADD https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz /tmp/debezium.tar.gz
RUN mkdir -p /plugins && tar -xzf /tmp/debezium.tar.gz -C /plugins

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
COPY --from=debezium /plugins/debezium-connector-postgres \
     /usr/share/confluent-hub-components/debezium-connector-postgres
