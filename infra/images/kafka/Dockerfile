# Apache Kafka broker + the Prometheus JMX exporter agent (enabled through KAFKA_OPTS
# in compose, with the rules in infra/configs/prometheus/jmx/kafka-broker.yml).
ARG KAFKA_VERSION=4.3.2
FROM apache/kafka:${KAFKA_VERSION}

ARG JMX_EXPORTER_VERSION=1.7.0
ARG JMX_EXPORTER_SHA256=0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9
# 755, not 644: --chmod also applies to the created /opt/jmx-exporter directory, which
# needs the execute bit for the non-root Kafka user to reach the jar
ADD --chmod=755 --checksum=sha256:${JMX_EXPORTER_SHA256} \
    https://github.com/prometheus/jmx_exporter/releases/download/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar \
    /opt/jmx-exporter/jmx_prometheus_javaagent.jar
