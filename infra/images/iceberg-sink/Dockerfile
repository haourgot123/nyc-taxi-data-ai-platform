# Kafka Connect worker with the Apache Iceberg sink connector.
# Apache Iceberg does not publish the connector runtime on Maven Central,
# so it is built from the release source tag.

ARG CONFLUENT_VERSION=7.5.0

# ---------- build: Iceberg Kafka Connect runtime ----------
FROM eclipse-temurin:17-jdk AS build
ARG ICEBERG_VERSION=1.10.1

# gradlew downloads its wrapper jar with curl; the build needs a real git checkout
# (it derives the version and git properties from the tag)
RUN apt-get update && apt-get install -y --no-install-recommends curl git \
    && rm -rf /var/lib/apt/lists/*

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
COPY --from=build /src/kafka-connect/kafka-connect-runtime/build/install/iceberg-kafka-connect-runtime \
     /usr/share/confluent-hub-components/iceberg-kafka-connect
