ARG SUPERSET_VERSION=5.0.0
FROM apache/superset:${SUPERSET_VERSION}

# The 5.x image is "lean": database drivers are not bundled.
# trino      -> SQLAlchemy dialect for the Trino query engine (data source)
# psycopg2   -> Postgres driver for Superset's own metadata database
USER root
RUN /app/docker/pip-install.sh --no-cache trino psycopg2-binary
USER superset
