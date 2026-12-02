#!/bin/bash
# Manage the Iceberg sink connector (Kafka CDC topics -> Iceberg Bronze tables).
#
# Usage: iceberg-sink.sh [register|status|delete]   (default: register)
#
# The connector config is a template: ${VAR} placeholders are filled from
# the repo-root .env (or from the environment) before being sent.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# Load .env when running on the host; inside a container vars come from the environment
if [[ -f "$ROOT_DIR/.env" ]]; then
  set -a; source "$ROOT_DIR/.env"; set +a
fi

CONFIG_FILE="$ROOT_DIR/infra/configs/iceberg/iceberg-sink-bronze.json"
CONNECTOR_NAME="$(basename "$CONFIG_FILE" .json)"
CONNECT_URL="${CONNECT_URL:-http://localhost:${ICEBERG_SINK_PORT:-8084}}"
CATALOG_URL="${CATALOG_URL:-http://localhost:${LAKEKEEPER_PORT:-8181}}"
# Coordination topic between the sink's coordinator and workers (must match the config).
# Broker auto topic creation is off, so it is created here
CONTROL_TOPIC="control-iceberg"
# Only these variables are substituted, so other "$" in the config stay untouched.
# The sink reads S3 with its own keys for now ("client-managed" access delegation)
TEMPLATE_VARS='${AWS_ACCESS_KEY_ID} ${AWS_SECRET_ACCESS_KEY} ${AWS_REGION} ${LAKEHOUSE_WAREHOUSE}'

wait_for() {
  local name="$1" url="$2"
  echo "Waiting for $name at $url ..."
  for _ in $(seq 1 30); do
    if curl -sf "$url" >/dev/null; then
      return 0
    fi
    sleep 2
  done
  echo "$name is not reachable at $url" >&2
  exit 1
}

create_control_topic() {
  # KAFKA_OPTS cleared: the broker's JMX agent setting must not apply to the CLI
  docker exec -e KAFKA_OPTS= broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
    --create --if-not-exists --topic "$CONTROL_TOPIC" --partitions 1 \
    --replication-factor "${KAFKA_REPLICATION_FACTOR:-1}" >/dev/null
  echo "Control topic '$CONTROL_TOPIC' ready"
}

# True when the connector already runs exactly this config. Every PUT is written to
# the config topic and can restart the connector, so deploys skip identical configs.
# Compared through /dev/fd, not argv: the config carries credentials
config_unchanged() {
  local desired="$1" current
  current=$(curl -sf "$CONNECT_URL/connectors/$CONNECTOR_NAME/config") || return 1
  jq -e -n --slurpfile want <(printf '%s' "$desired") --slurpfile have <(printf '%s' "$current") \
    '($want[0] | del(.name)) == ($have[0] | del(.name))' >/dev/null
}

register() {
  # The warehouse and the bronze namespace come from `make lakekeeper-bootstrap`
  wait_for "Lakekeeper catalog" "$CATALOG_URL/health"
  create_control_topic
  wait_for "Kafka Connect (iceberg-sink)" "$CONNECT_URL/connectors"
  local desired
  desired=$(envsubst "$TEMPLATE_VARS" < "$CONFIG_FILE")
  if config_unchanged "$desired"; then
    echo "Connector '$CONNECTOR_NAME' already runs this config"
    status
    return
  fi
  echo "Registering connector '$CONNECTOR_NAME'"
  # PUT is idempotent: creates the connector or updates its config
  printf '%s' "$desired" \
    | curl -sS --fail-with-body -X PUT \
        -H 'Content-Type: application/json' \
        --data @- \
        "$CONNECT_URL/connectors/$CONNECTOR_NAME/config" \
    | jq '{name, tasks}'
  sleep 3
  status
}

status() {
  curl -sS "$CONNECT_URL/connectors/$CONNECTOR_NAME/status" | jq .
}

delete() {
  echo "Deleting connector '$CONNECTOR_NAME'"
  curl -sS --fail-with-body -X DELETE "$CONNECT_URL/connectors/$CONNECTOR_NAME"
  echo "Deleted. Iceberg tables and data files are kept."
}

case "${1:-register}" in
  register) register ;;
  status)   status ;;
  delete)   delete ;;
  *)
    echo "Usage: $0 [register|status|delete]" >&2
    exit 1
    ;;
esac
