# Every command for running the stack. `make` (or `make help`) lists them.
# Target names are referenced from docs/, alert annotations and DAG comments: keep them.

SHELL := /bin/bash
.DEFAULT_GOAL := help

COMPOSE := docker compose -f infra/dockers/compose.yaml
SPARK_RUN := $(COMPOSE) run --rm spark-jobs
DEMAND_RUN := $(COMPOSE) run --rm demand-forecast
CDC_CONNECTOR := ./scripts/cdc-connector.sh
ICEBERG_SINK := ./scripts/iceberg-sink.sh

# Value of a variable in .env, e.g. $(call env,PROMETHEUS_PORT)
env = $(shell grep -m1 '^$(1)=' .env 2>/dev/null | cut -d= -f2-)

PROMTOOL = docker run --rm --entrypoint promtool \
	-v "$(CURDIR)/infra/configs/prometheus:/etc/prometheus:ro" \
	prom/prometheus:$(call env,PROMETHEUS_VERSION)

# ===== Help =====
.PHONY: help
help: ## List the commands
	@awk 'BEGIN {FS = ":.*## "} \
		/^# =====/ {gsub(/^# =+ | =+$$/, ""); printf "\n\033[1m%s\033[0m\n", $$0} \
		/^[a-zA-Z0-9_%-]+:.*## / {sub(/%/, "<group>", $$1); printf "  \033[36m%-24s\033[0m %s\n", $$1, $$2}' \
		$(MAKEFILE_LIST)
	@echo
	@echo "Groups: $(GROUPS)"

# ===== Deploy =====
.PHONY: deploy status simulator
deploy: ## Install or update everything: images, containers, catalog, connectors, dashboards
	@bash ./scripts/deploy.sh deploy

status: ## Containers + connector states; fails if anything is unhealthy
	@bash ./scripts/deploy.sh status

simulator: ## Start the trip simulator (replays NYC taxi trips into the CDC source DB)
	$(COMPOSE) --profile simulator up -d --no-build simulator

# ===== Service groups (make up-kafka, make logs-airflow, ...) =====
# The services each group owns. `up-<group>` also starts what they depend on in
# other groups (up-connect starts Postgres and Kafka first); `stop-<group>` stops
# only the group itself. Containers and volumes are kept: data is never deleted.
GROUP_source     := postgresql
GROUP_kafka      := broker schema-registry kafka-ui
GROUP_connect    := debezium iceberg-sink
GROUP_lakehouse  := lakekeeper-db lakekeeper-migrate lakekeeper trino
GROUP_superset   := superset-db superset-init superset
GROUP_airflow    := airflow-db airflow-init airflow-apiserver airflow-scheduler airflow-dag-processor
GROUP_mlflow     := mlflow-db mlflow
GROUP_monitoring := prometheus alertmanager grafana cadvisor node-exporter kminion \
                    postgres-exporter statsd-exporter
GROUPS := source kafka connect lakehouse superset airflow mlflow monitoring

# Services of the group in the target name (% = group); unknown group -> error
group = $(or $(GROUP_$*),$(error Unknown group "$*". Groups: $(GROUPS)))

up-%: ## Start a group and wait until it is healthy
	$(COMPOSE) up -d --no-build --wait $(group)

stop-%: ## Stop a group (containers and data are kept)
	$(COMPOSE) stop $(group)

restart-%: ## Restart a group's containers (does not pick up compose / .env changes: use up-<group>)
	$(COMPOSE) restart $(group)

logs-%: ## Follow a group's logs (last 100 lines each)
	$(COMPOSE) logs -f --tail 100 $(group)

ps-%: ## Show a group's containers
	$(COMPOSE) ps -a $(group)

# ===== Catalog and connectors (make deploy applies them; run one alone to re-apply it) =====
.PHONY: lakekeeper-bootstrap cdc-connector cdc-connector-status cdc-connector-delete \
        iceberg-sink iceberg-sink-status iceberg-sink-delete
lakekeeper-bootstrap: ## Create the Lakekeeper warehouse + namespaces (before iceberg-sink)
	@bash ./scripts/lakekeeper-bootstrap.sh

cdc-connector: ## Register or update the Debezium Postgres CDC connector
	@bash $(CDC_CONNECTOR) register

cdc-connector-status: ## State of the CDC connector and its task
	@bash $(CDC_CONNECTOR) status

cdc-connector-delete: ## Delete the CDC connector
	@bash $(CDC_CONNECTOR) delete

iceberg-sink: ## Register or update the Iceberg sink (CDC topics -> bronze.* tables)
	@bash $(ICEBERG_SINK) register

iceberg-sink-status: ## State of the Iceberg sink and its task
	@bash $(ICEBERG_SINK) status

iceberg-sink-delete: ## Delete the Iceberg sink
	@bash $(ICEBERG_SINK) delete

# ===== Spark batch jobs (each run is a throwaway container, ~2GB RAM) =====
# ARGS="--full-refresh" ignores watermarks and reprocesses everything
.PHONY: spark-build spark-test spark-silver spark-gold spark-all
spark-build: ## Build the spark-jobs image
	$(COMPOSE) --profile spark build spark-jobs

spark-test: ## Unit tests in the spark-jobs image
	$(SPARK_RUN) test

spark-silver: ## Bronze -> Silver: dedup CDC, clean, enrich, MERGE (bad rows -> quarantine)
	$(SPARK_RUN) bronze_to_silver $(ARGS)

spark-gold: ## Silver -> Gold: recompute the changed days of the marts
	$(SPARK_RUN) silver_to_gold $(ARGS)

spark-all: ## Bronze -> Silver -> Gold in one run
	$(SPARK_RUN) all $(ARGS)

# ===== Demand model (demand-forecast/; MLflow UI at http://localhost:$MLFLOW_PORT) =====
# Exit code 99 = nothing to do (the Airflow task ends skipped)
.PHONY: demand-build demand-test demand-retrain demand-predict
demand-build: ## Build the demand-forecast image
	$(COMPOSE) --profile ml build demand-forecast

demand-test: ## Unit tests in the demand-forecast image
	$(COMPOSE) run --rm --no-deps --entrypoint pytest demand-forecast -q -p no:cacheprovider

demand-retrain: ## Retrain as the DAG does; ARGS=--force trains without a week of new data
	$(DEMAND_RUN) train $(ARGS)

demand-predict: ## Forecast every origin not scored yet into ml.demand_forecast
	$(DEMAND_RUN) predict $(ARGS)

# ===== Trino (read-only SQL over the lakehouse) =====
.PHONY: trino-cli trino-query
trino-cli: ## Interactive SQL shell on the lakehouse catalog
	$(COMPOSE) exec trino trino --catalog lakehouse

trino-query: ## One query: make trino-query Q="SHOW TABLES FROM gold"
	@$(COMPOSE) exec -T trino trino --catalog lakehouse --output-format ALIGNED --execute "$(Q)" 2>&1 \
		| grep -vE "jline|Unable to create a system terminal"

# ===== Superset (BI) =====
.PHONY: superset-bootstrap
superset-bootstrap: ## Create or update the Trino connection, datasets, charts and dashboards
	$(COMPOSE) exec -T superset python /app/bootstrap/bootstrap.py

# ===== Airflow (orchestration) =====
.PHONY: airflow-dags airflow-trigger
airflow-dags: ## List DAGs and DAG import errors
	@$(COMPOSE) exec -T airflow-scheduler airflow dags list
	@$(COMPOSE) exec -T airflow-scheduler airflow dags list-import-errors

airflow-trigger: ## Run a DAG now: make airflow-trigger DAG=lakehouse_refresh
	$(COMPOSE) exec -T airflow-scheduler airflow dags trigger $(DAG)

# ===== Monitoring (Prometheus + Grafana) =====
.PHONY: grafana-dashboards prometheus-test prometheus-reload
grafana-dashboards: ## Regenerate the dashboard JSON (infra/configs/grafana/build_dashboards.py)
	python3 infra/configs/grafana/build_dashboards.py

prometheus-test: ## Unit-test the alert rules: which alerts fire and which stay quiet
	$(PROMTOOL) test rules /etc/prometheus/tests/alerts_test.yml

prometheus-reload: prometheus-test ## Check config + rules, test them, then hot-reload Prometheus
	$(PROMTOOL) check config /etc/prometheus/prometheus.yml
	curl -sf -X POST http://localhost:$(call env,PROMETHEUS_PORT)/-/reload && echo "Prometheus reloaded"
