#!/bin/bash
# One-shot Superset setup; safe to run on every `docker compose up`.
set -euo pipefail

# Create / migrate the metadata schema
superset db upgrade

# Create the admin account (exits quietly if the user already exists)
superset fab create-admin \
  --username "${SUPERSET_ADMIN_USER}" \
  --password "${SUPERSET_ADMIN_PASSWORD}" \
  --firstname Admin \
  --lastname User \
  --email admin@example.com

# Default roles and permissions
superset init
