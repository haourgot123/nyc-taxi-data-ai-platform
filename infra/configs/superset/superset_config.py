"""Superset configuration (loaded from /app/pythonpath by the official image)."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Superset's own metadata (users, charts, dashboards) lives in a dedicated Postgres
SQLALCHEMY_DATABASE_URI = (
    "postgresql+psycopg2://superset:{password}@superset-db:5432/superset".format(
        password=os.environ["SUPERSET_DB_PASSWORD"]
    )
)

# Single-node local setup: in-process caches, no Redis
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
DATA_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
RATELIMIT_STORAGE_URI = "memory://"

# Gold marts are pre-aggregated; this caps accidental large raw queries in charts
ROW_LIMIT = 50000
SQL_MAX_ROW = 100000
