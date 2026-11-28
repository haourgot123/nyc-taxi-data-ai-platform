ARG AIRFLOW_VERSION=3.1.3
FROM apache/airflow:${AIRFLOW_VERSION}
ARG AIRFLOW_VERSION

# docker -> DockerOperator (runs the Spark job image)
# trino  -> SQL data quality checks against the lakehouse
# fab    -> username/password login for the web UI
# Pinning apache-airflow keeps pip from upgrading Airflow itself
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      apache-airflow-providers-docker \
      apache-airflow-providers-trino \
      apache-airflow-providers-fab
