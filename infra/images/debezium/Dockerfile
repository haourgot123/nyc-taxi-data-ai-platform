# Kafka Connect worker for CDC capture: Postgres WAL -> Kafka (Debezium source plugin).
# The Confluent base ships the Avro converter (Schema Registry), which the Debezium
# images stopped bundling in 2.0.

ARG CONFLUENT_VERSION=7.9.11

# ---------- fetch: Debezium Postgres connector plugin ----------
# Pre-built plugin from Maven Central (nothing is compiled); this stage only unpacks it
FROM alpine:3.22 AS debezium
ARG DEBEZIUM_VERSION=2.7.3.Final
# Maven Central only publishes SHA-1 for this artifact: the SHA-256 below was computed
# from the download after checking it against that SHA-1. Update both args together
ARG DEBEZIUM_SHA256=9bf3f06419d30c57eb9d0d2e717f8148bcf35eb174e1dc7f1acc182da803d9f1
ADD --checksum=sha256:${DEBEZIUM_SHA256} \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz \
    /tmp/debezium.tar.gz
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

COPY --from=debezium /plugins/debezium-connector-postgres \
     /usr/share/confluent-hub-components/debezium-connector-postgres
