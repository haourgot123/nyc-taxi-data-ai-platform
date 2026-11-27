CDC_CONNECTOR := ./scripts/cdc-connector.sh
ICEBERG_SINK := ./scripts/iceberg-sink.sh

.PHONY: cdc-connector cdc-connector-status cdc-connector-delete \
        iceberg-sink iceberg-sink-status iceberg-sink-delete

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
