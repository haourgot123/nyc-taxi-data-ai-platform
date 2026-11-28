#!/bin/bash
# Run a lakehouse job with spark-submit in local mode.
# Usage: run-job.sh <bronze_to_silver|silver_to_gold|all|maintenance> [--full-refresh]
#        run-job.sh test   # run the unit tests
set -euo pipefail

if [[ "${1:-}" == "test" ]]; then
  shift
  # The image filesystem is read-only for the spark user: skip pytest's cache dir
  exec python3 -m pytest -q -p no:cacheprovider "$@"
fi

exec /opt/spark/bin/spark-submit \
  --master "local[*]" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-1536m}" \
  /opt/spark-jobs/main.py "$@"
