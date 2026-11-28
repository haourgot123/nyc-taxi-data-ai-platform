#!/bin/bash
# One-time setup of the Lakekeeper catalog (idempotent, safe to re-run):
#   1. bootstrap the server (accept terms, first admin)
#   2. create the lakehouse warehouse on S3 (infra/configs/lakekeeper/warehouse.json)
#   3. create the bronze / silver / gold namespaces
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# Load .env when running on the host; inside a container vars come from the environment
if [[ -f "$ROOT_DIR/.env" ]]; then
  set -a; source "$ROOT_DIR/.env"; set +a
fi

LAKEKEEPER_URL="${LAKEKEEPER_URL:-http://localhost:${LAKEKEEPER_PORT:-8181}}"
WAREHOUSE="${LAKEHOUSE_WAREHOUSE:-lakehouse}"
WAREHOUSE_FILE="$ROOT_DIR/infra/configs/lakekeeper/warehouse.json"
NAMESPACES=(bronze silver gold)
# Only these variables are substituted, so other "$" in the config stay untouched
TEMPLATE_VARS='${LAKEHOUSE_WAREHOUSE} ${LAKEHOUSE_BUCKET} ${AWS_REGION} ${AWS_ACCESS_KEY_ID} ${AWS_SECRET_ACCESS_KEY}'

wait_for_lakekeeper() {
  echo "Waiting for Lakekeeper at $LAKEKEEPER_URL ..."
  for _ in $(seq 1 30); do
    if curl -sf "$LAKEKEEPER_URL/health" >/dev/null; then
      return 0
    fi
    sleep 2
  done
  echo "Lakekeeper is not reachable at $LAKEKEEPER_URL" >&2
  exit 1
}

bootstrap() {
  if [[ "$(curl -sf "$LAKEKEEPER_URL/management/v1/info" | jq -r '.bootstrapped')" == "true" ]]; then
    echo "Server already bootstrapped"
    return
  fi
  curl -sS --fail-with-body -X POST -H 'Content-Type: application/json' \
    -d '{"accept-terms-of-use": true}' \
    "$LAKEKEEPER_URL/management/v1/bootstrap" >/dev/null
  echo "Server bootstrapped"
}

create_warehouse() {
  if curl -sf "$LAKEKEEPER_URL/management/v1/warehouse" \
      | jq -e --arg w "$WAREHOUSE" '.warehouses[] | select(.name == $w)' >/dev/null; then
    echo "Warehouse '$WAREHOUSE' already exists"
    return
  fi
  # Lakekeeper validates the storage (writes, reads and deletes a test file) before saving.
  # The response is not printed: the request carries the S3 credentials
  LAKEHOUSE_WAREHOUSE="$WAREHOUSE" envsubst "$TEMPLATE_VARS" < "$WAREHOUSE_FILE" \
    | curl -sS --fail-with-body -o /dev/null -X POST -H 'Content-Type: application/json' \
        --data @- "$LAKEKEEPER_URL/management/v1/warehouse"
  echo "Created warehouse '$WAREHOUSE' on s3://$LAKEHOUSE_BUCKET/$WAREHOUSE"
}

create_namespaces() {
  # Catalog API paths are scoped by a per-warehouse prefix (the warehouse id) from /config
  local prefix code
  prefix=$(curl -sf "$LAKEKEEPER_URL/catalog/v1/config?warehouse=$WAREHOUSE" \
    | jq -r '.overrides.prefix // .defaults.prefix')
  for ns in "${NAMESPACES[@]}"; do
    # 200 = created, 409 = already exists; anything else is an error
    code=$(curl -s -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
      -d "{\"namespace\": [\"$ns\"]}" "$LAKEKEEPER_URL/catalog/v1/$prefix/namespaces")
    case "$code" in
      200) echo "Created namespace '$ns'" ;;
      409) echo "Namespace '$ns' already exists" ;;
      *)   echo "Failed to create namespace '$ns' (HTTP $code)" >&2; exit 1 ;;
    esac
  done
}

wait_for_lakekeeper
bootstrap
create_warehouse
create_namespaces
