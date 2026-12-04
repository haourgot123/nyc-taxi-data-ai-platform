CDC_CONNECTOR := ./scripts/cdc-connector.sh
ICEBERG_SINK := ./scripts/iceberg-sink.sh
COMPOSE := docker compose -f infra/dockers/compose.yaml
SPARK_RUN := $(COMPOSE) run --rm spark-jobs
DEMAND_RUN := $(COMPOSE) run --rm demand-forecast

.PHONY: deploy status simulator \
        lakekeeper-bootstrap cdc-connector cdc-connector-status cdc-connector-delete \
        iceberg-sink iceberg-sink-status iceberg-sink-delete \
        spark-build spark-test spark-silver spark-gold spark-all \
        demand-build demand-test demand-retrain demand-predict \
        trino-cli trino-query superset-bootstrap airflow-dags airflow-trigger \
        grafana-dashboards prometheus-test prometheus-reload

# ----- Deploy: the same command for the first install and every update -----
# Build the images (IMAGE_TAG=local) or pull the CI-built ones (IMAGE_TAG=<git sha>),
# start the stack, register catalog / connectors / dashboards, then check health.
# See scripts/deploy.sh
deploy:
	@bash ./scripts/deploy.sh deploy

# Containers + connectors at a glance; fails if something is unhealthy
status:
	@bash ./scripts/deploy.sh status

# Start the trip simulator: replays NYC taxi trips into the CDC source DB
simulator:
	$(COMPOSE) --profile simulator up -d --no-build simulator

# ----- Catalog and connectors: `make deploy` applies them; run one alone to re-apply it -----
# Create the Lakekeeper warehouse + bronze/silver/gold namespaces (idempotent).
# Must run before the Iceberg sink is registered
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
	$(COMPOSE) --profile spark build spark-jobs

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

# ----- Demand model (demand-forecast/; MLflow UI at http://localhost:$MLFLOW_PORT) -----
demand-build:
	$(COMPOSE) --profile ml build demand-forecast

demand-test:
	$(COMPOSE) run --rm --no-deps --entrypoint pytest demand-forecast -q -p no:cacheprovider

# Retrain now, as the demand_model_retrain DAG does. Exit code 99 = not enough new data;
# ARGS="--force" trains anyway (the result is still only promoted if it is better)
demand-retrain:
	$(DEMAND_RUN) train $(ARGS)

# Forecast every origin not scored yet into ml.demand_forecast, as the
# demand_forecast_predict DAG does after each Gold refresh. Exit code 99 = nothing new
demand-predict:
	$(DEMAND_RUN) predict $(ARGS)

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
