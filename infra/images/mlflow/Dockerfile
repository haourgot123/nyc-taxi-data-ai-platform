# MLflow tracking server + model registry.
# Built from python:slim instead of the upstream image: the server needs the Postgres
# driver (backend store) and boto3 (S3 artifact store), which the slim upstream image
# does not ship, and the "-full" one bundles ML frameworks the server never uses.
ARG PYTHON_VERSION=3.12
FROM python:${PYTHON_VERSION}-slim
ARG MLFLOW_VERSION=3.18.0

RUN pip install --no-cache-dir \
      "mlflow==${MLFLOW_VERSION}" \
      "psycopg[binary]" \
      boto3

# Never run the server as root
RUN useradd --uid 1000 --create-home mlflow
USER mlflow
WORKDIR /home/mlflow
EXPOSE 5000
