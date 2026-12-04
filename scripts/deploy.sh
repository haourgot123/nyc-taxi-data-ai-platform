#!/bin/bash
# One entry point to install or update the whole stack, locally or on the server.
#
# Usage: deploy.sh [deploy|check|status]   (default: deploy)
#
#   deploy  check -> images -> up -> bootstrap -> status. Every step is idempotent, so the
#           same command does the first install and every later update.
#   check   required tools and .env are in place (also run by deploy)
#   status  containers + connectors at a glance; exits non-zero if something is unhealthy
#
# Images: with IMAGE_TAG=local (the default) they are built here. Any other tag pulls
# $IMAGE_PREFIX/<name>:<version>-$IMAGE_TAG, i.e. what CI pushed, e.g.
#   IMAGE_PREFIX=ghcr.io/haourgot123/nyc-taxi-data-ai-platform IMAGE_TAG=<git sha> deploy.sh
# The tag is then written into .env, so later docker compose commands keep using it.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
ENV_FILE="$ROOT_DIR/.env"
COMPOSE=(docker compose -f "$ROOT_DIR/infra/dockers/compose.yaml")
# Images outside the default profile must exist too: Airflow starts spark-jobs and
# demand-forecast containers itself, and the simulator is started on demand (make simulator)
ALL_PROFILES=(--profile spark --profile ml --profile simulator)
WAIT_TIMEOUT="${WAIT_TIMEOUT:-600}"

# Image values given in the environment (CI) win over .env, as in docker compose
ENV_IMAGE_PREFIX="${IMAGE_PREFIX:-}"
ENV_IMAGE_TAG="${IMAGE_TAG:-}"
if [[ -f "$ENV_FILE" ]]; then
  set -a; source "$ENV_FILE"; set +a
fi
IMAGE_PREFIX="${ENV_IMAGE_PREFIX:-${IMAGE_PREFIX:-nyc-taxi}}"
IMAGE_TAG="${ENV_IMAGE_TAG:-${IMAGE_TAG:-local}}"
export IMAGE_PREFIX IMAGE_TAG

step() {
  printf '\n==> %s\n' "$*"
}

check() {
  local missing=() cmd placeholders
  for cmd in docker curl jq envsubst; do
    command -v "$cmd" >/dev/null || missing+=("$cmd")
  done
  docker compose version >/dev/null 2>&1 || missing+=("docker-compose-plugin")
  if ((${#missing[@]})); then
    echo "Missing tools: ${missing[*]} (Ubuntu: apt install jq gettext-base curl)" >&2
    exit 1
  fi

  if [[ ! -f "$ENV_FILE" ]]; then
    echo "No .env: run 'cp .env.example .env' and fill it in" >&2
    exit 1
  fi
  # Variable names only: never print secret values
  placeholders=$(grep -E '^[A-Z0-9_]+=.*(change-me|your-)' "$ENV_FILE" | cut -d= -f1 | paste -sd' ' - || true)
  if [[ -n "$placeholders" ]]; then
    if [[ "$IMAGE_TAG" == local ]]; then
      echo "Warning: placeholder values left in .env: $placeholders"
    else
      echo "Placeholder values left in .env: $placeholders" >&2
      exit 1
    fi
  fi
  echo "Tools and .env OK (images: $IMAGE_PREFIX/*:*-$IMAGE_TAG)"
}

images() {
  if [[ "$IMAGE_TAG" == local ]]; then
    "${COMPOSE[@]}" "${ALL_PROFILES[@]}" build
  else
    "${COMPOSE[@]}" "${ALL_PROFILES[@]}" pull --quiet
    pin_image_vars
  fi
}

# Record the deployed images in .env: a later `docker compose ...` by hand must resolve
# the same tags instead of falling back to the -local defaults
pin_image_vars() {
  local tmp
  tmp=$(mktemp)
  awk -v p="$IMAGE_PREFIX" -v t="$IMAGE_TAG" '
    /^IMAGE_PREFIX=/ { print "IMAGE_PREFIX=" p; seen_p = 1; next }
    /^IMAGE_TAG=/    { print "IMAGE_TAG=" t;    seen_t = 1; next }
    { print }
    END {
      if (!seen_p) print "IMAGE_PREFIX=" p
      if (!seen_t) print "IMAGE_TAG=" t
    }
  ' "$ENV_FILE" > "$tmp"
  if ! cmp -s "$tmp" "$ENV_FILE"; then
    # Overwrite in place: keeps the file's owner and 600 mode
    cat "$tmp" > "$ENV_FILE"
    echo "Pinned IMAGE_PREFIX / IMAGE_TAG=$IMAGE_TAG in .env"
  fi
  rm -f "$tmp"
}

up() {
  # --no-build: a missing image must fail here, never turn into a silent build on the server.
  # --wait: returns once every container is healthy (or running, without a health check)
  "${COMPOSE[@]}" up -d --no-build --wait --wait-timeout "$WAIT_TIMEOUT"
}

bootstrap() {
  bash "$SCRIPT_DIR/lakekeeper-bootstrap.sh"
  # The sink needs the bronze namespace created just above
  bash "$SCRIPT_DIR/cdc-connector.sh" register
  bash "$SCRIPT_DIR/iceberg-sink.sh" register
  superset_dashboards
}

# Dashboards as code. Their datasets read the Gold tables, which only exist after the
# first lakehouse_refresh run, so this is skipped until then
superset_dashboards() {
  if docker exec trino trino --catalog lakehouse --execute "SHOW TABLES FROM gold" 2>/dev/null | grep -q .; then
    docker exec superset python /app/bootstrap/bootstrap.py
  else
    echo "No Gold tables yet: Superset dashboards are created by the next deploy after the" \
      "first lakehouse_refresh run (or now with: make superset-bootstrap)"
  fi
}

# Prints "<connector> <state>" and fails unless the connector and all its tasks are RUNNING
connector_ok() {
  local name="$1" url="$2" state
  state=$(curl -sf "$url/connectors/$name/status" \
    | jq -r 'if (.tasks | length) == 0 then "NO_TASKS"
             else [.connector.state, .tasks[].state] | unique | join(",") end') \
    || state="UNREACHABLE"
  printf '  %-24s %s\n' "$name" "$state"
  [[ "$state" == RUNNING ]]
}

status() {
  local failed=0 bad
  "${COMPOSE[@]}" ps --format 'table {{.Name}}\t{{.Image}}\t{{.Status}}'

  bad=$("${COMPOSE[@]}" ps --format '{{.Name}} {{.Status}}' | grep -E 'unhealthy|Restarting' || true)
  if [[ -n "$bad" ]]; then
    printf '\nUnhealthy containers:\n%s\n' "$bad"
    failed=1
  fi

  echo
  echo "Connectors:"
  connector_ok debezium-postgres-cdc "http://localhost:${DEBEZIUM_PORT:-8083}" || failed=1
  connector_ok iceberg-sink-bronze "http://localhost:${ICEBERG_SINK_PORT:-8084}" || failed=1

  if ((failed)); then
    echo "Something is not healthy (see above)" >&2
    return 1
  fi
  echo "All healthy"
}

deploy() {
  step "Checking tools and .env"
  check
  if [[ "$IMAGE_TAG" == local ]]; then
    step "Building images"
  else
    step "Pulling images tagged $IMAGE_TAG"
  fi
  images
  step "Starting the stack (waiting up to ${WAIT_TIMEOUT}s for health checks)"
  up
  step "Registering catalog, connectors and dashboards"
  bootstrap
  step "Status"
  status
}

case "${1:-deploy}" in
  deploy) deploy ;;
  check)  check ;;
  status) status ;;
  *)
    echo "Usage: $0 [deploy|check|status]" >&2
    exit 1
    ;;
esac
