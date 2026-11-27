#!/bin/sh
# Container entrypoint: fetch data if missing, ensure schema, then replay.
# Extra arguments are passed to `simulator replay` (e.g. --speed 600).
set -e

simulator download
simulator init-db
exec simulator replay "$@"
