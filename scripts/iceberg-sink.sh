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
CATALOG_URL="${CATALOG_URL:-http://localhost:${ICEBERG_REST_PORT:-8181}}"
NAMESPACE="bronze"
# Only these variables are substituted, so other "$" in the config stay untouched
TEMPLATE_VARS='${AWS_ACCESS_KEY_ID} ${AWS_SECRET_ACCESS_KEY} ${AWS_REGION}'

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

create_namespace() {
  # 200 = created, 409 = already exists; anything else is an error
  local code
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST \
    -H 'Content-Type: application/json' \
    -d "{\"namespace\": [\"$NAMESPACE\"]}" \
    "$CATALOG_URL/v1/namespaces")
  case "$code" in
    200) echo "Created namespace '$NAMESPACE'" ;;
    409) echo "Namespace '$NAMESPACE' already exists" ;;
    *)   echo "Failed to create namespace '$NAMESPACE' (HTTP $code)" >&2; exit 1 ;;
  esac
}

register() {
  wait_for "Iceberg REST catalog" "$CATALOG_URL/v1/config"
  create_namespace
  wait_for "Kafka Connect (iceberg-sink)" "$CONNECT_URL/connectors"
  echo "Registering connector '$CONNECTOR_NAME'"
  # PUT is idempotent: creates the connector or updates its config
  envsubst "$TEMPLATE_VARS" < "$CONFIG_FILE" \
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
