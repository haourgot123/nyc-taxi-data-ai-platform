#!/bin/bash
# Manage the Debezium Postgres CDC connector on Kafka Connect.
#
# Usage: cdc-connector.sh [register|status|delete]   (default: register)
#
# The connector config is a template: ${VAR} placeholders are filled from
# the repo-root .env (or from the environment) before being sent.
# Topics are created by the connector itself (topic.creation.*): the broker has
# auto topic creation turned off.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# Load .env when running on the host; inside a container vars come from the environment
if [[ -f "$ROOT_DIR/.env" ]]; then
  set -a; source "$ROOT_DIR/.env"; set +a
fi

CONFIG_FILE="$ROOT_DIR/infra/configs/debezium/debezium-postgres-cdc.json"
CONNECTOR_NAME="$(basename "$CONFIG_FILE" .json)"
CONNECT_URL="${CONNECT_URL:-http://localhost:${DEBEZIUM_PORT:-8083}}"
# Only these variables are substituted, so other "$" in the config stay untouched
TEMPLATE_VARS='${POSTGRES_USER} ${POSTGRES_PASSWORD} ${POSTGRES_DB} ${CDC_TABLE_INCLUDE_LIST} ${KAFKA_REPLICATION_FACTOR}'

wait_for_connect() {
  echo "Waiting for Kafka Connect at $CONNECT_URL ..."
  for _ in $(seq 1 30); do
    if curl -sf "$CONNECT_URL/connectors" >/dev/null; then
      return 0
    fi
    sleep 2
  done
  echo "Kafka Connect is not reachable at $CONNECT_URL" >&2
  exit 1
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
  wait_for_connect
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
  echo "Deleted. Note: the replication slot 'debezium_cdc' still exists in Postgres."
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
