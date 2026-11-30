CDC_CONNECTOR := ./scripts/cdc-connector.sh
ICEBERG_SINK := ./scripts/iceberg-sink.sh
SPARK_RUN := docker compose -f infra/dockers/compose.yaml run --rm spark-jobs

.PHONY: lakekeeper-bootstrap cdc-connector cdc-connector-status cdc-connector-delete \
        iceberg-sink iceberg-sink-status iceberg-sink-delete \
        spark-build spark-test spark-silver spark-gold spark-all \
        trino-cli trino-query superset-bootstrap airflow-dags airflow-trigger \
        grafana-dashboards prometheus-test prometheus-reload

# Create the Lakekeeper warehouse + bronze/silver/gold namespaces (idempotent).
# Run once after the first `up`, before registering the Iceberg sink
lakekeeper-bootstrap:
	@bash ./scripts/lakekeeper-bootstrap.sh

# Register (or update) the Debezium Postgres CDC connector
cdc-connector:
	@bash $(CDC_CONNECTOR) register

cdc-connector-status:
	@bash $(CDC_CONNECTOR) status

cdc-connector-delete:
	@bash $(CDC_CONNECTOR) delete

# Register (or update) the Iceberg sink: Kafka CDC topics -> bronze.* tables
iceberg-sink:
	@bash $(ICEBERG_SINK) register

iceberg-sink-status:
	@bash $(ICEBERG_SINK) status

iceberg-sink-delete:
	@bash $(ICEBERG_SINK) delete

# ----- Spark batch jobs (each runs in a throwaway container) -----
# Pass ARGS="--full-refresh" to ignore watermarks and reprocess everything.
# Each run needs ~2GB RAM: stop the simulator / control-center first on small machines.
spark-build:
	docker compose -f infra/dockers/compose.yaml --profile spark build spark-jobs

spark-test:
	$(SPARK_RUN) test

# Bronze -> Silver: dedup CDC, clean, enrich, MERGE (bad rows -> silver.trips_quarantine)
spark-silver:
	$(SPARK_RUN) bronze_to_silver $(ARGS)

# Silver -> Gold: recompute changed days of the marts
spark-gold:
	$(SPARK_RUN) silver_to_gold $(ARGS)

spark-all:
	$(SPARK_RUN) all $(ARGS)

# ----- Trino (read-only SQL over the lakehouse) -----
# Interactive shell, e.g. SELECT * FROM gold.mart_kpi_daily;
trino-cli:
	docker exec -it trino trino --catalog lakehouse

# One-off query: make trino-query Q="SHOW TABLES FROM gold"
trino-query:
	@docker exec trino trino --catalog lakehouse --output-format ALIGNED --execute "$(Q)" 2>&1 \
		| grep -vE "jline|Unable to create a system terminal"

# ----- Superset (BI) -----
# Create/update the Trino connection, datasets, charts and dashboards (idempotent)
superset-bootstrap:
	docker exec superset python /app/bootstrap/bootstrap.py

# ----- Airflow (orchestration) -----
# List DAGs and any DAG import errors
airflow-dags:
	@docker exec airflow-scheduler airflow dags list
	@docker exec airflow-scheduler airflow dags list-import-errors

# Trigger a DAG run now: make airflow-trigger DAG=lakehouse_refresh
airflow-trigger:
	docker exec airflow-scheduler airflow dags trigger $(DAG)

# ----- Monitoring (Prometheus + Grafana) -----
# Regenerate the dashboard JSON from infra/configs/grafana/build_dashboards.py
grafana-dashboards:
	python3 infra/configs/grafana/build_dashboards.py

# Unit-test the alert rules (infra/configs/prometheus/tests): which alerts fire, and
# which must stay quiet (e.g. data gaps while the host sleeps)
prometheus-test:
	docker run --rm --entrypoint promtool -v "$(CURDIR)/infra/configs/prometheus:/etc/prometheus:ro" \
		-w /etc/prometheus/tests prom/prometheus:$$(grep ^PROMETHEUS_VERSION= .env | cut -d= -f2) test rules alerts_test.yml

# Validate the Prometheus config + alert rules, test them, then hot-reload
prometheus-reload: prometheus-test
	docker run --rm --entrypoint promtool -v "$(CURDIR)/infra/configs/prometheus:/etc/prometheus:ro" \
		prom/prometheus:$$(grep ^PROMETHEUS_VERSION= .env | cut -d= -f2) check config /etc/prometheus/prometheus.yml
	curl -sf -X POST http://localhost:$$(grep ^PROMETHEUS_PORT= .env | cut -d= -f2)/-/reload && echo "Prometheus reloaded"
