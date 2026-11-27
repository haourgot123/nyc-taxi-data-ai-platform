ARG SPARK_VERSION=3.5.7
FROM apache/spark:${SPARK_VERSION}-python3

ARG ICEBERG_VERSION=1.10.1
# Iceberg runtime is built per Spark minor + Scala version; keep in sync with SPARK_VERSION
ARG ICEBERG_SPARK_RUNTIME=iceberg-spark-runtime-3.5_2.12
ARG MAVEN=https://repo1.maven.org/maven2/org/apache/iceberg

USER root

# Iceberg Spark integration + AWS SDK bundle (S3FileIO)
ADD --chmod=644 ${MAVEN}/${ICEBERG_SPARK_RUNTIME}/${ICEBERG_VERSION}/${ICEBERG_SPARK_RUNTIME}-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar /opt/spark/jars/

# Make pyspark importable by plain `python` too (pytest), not only via spark-submit
RUN ln -s /opt/spark/python/lib/py4j-*-src.zip /opt/spark/python/lib/py4j-src.zip
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-src.zip

WORKDIR /opt/spark-jobs
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir . pytest
COPY main.py run-job.sh ./
COPY tests ./tests
RUN chmod +x run-job.sh

USER spark
ENTRYPOINT ["/opt/spark-jobs/run-job.sh"]
