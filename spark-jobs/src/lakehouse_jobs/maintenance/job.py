"""Iceberg table maintenance: compaction, manifest rewrite, snapshot expiry, orphan cleanup.

Iceberg exposes these operations only as stored procedures (`CALL catalog.system.*`),
there is no PySpark DataFrame API for them, so this module builds the CALL statements.
The statement builders are pure functions (unit-tested); `run` executes them.
"""

import logging
from datetime import datetime, timedelta, timezone
from typing import List, Optional

from pyspark.sql import SparkSession

from lakehouse_jobs import ddl
from lakehouse_jobs.common.spark import CATALOG

log = logging.getLogger(__name__)

# Written by the demand-forecast `predict` job (pyiceberg), one small commit per refresh
DEMAND_FORECAST = "ml.demand_forecast"
# Tables written in small increments (Kafka sink every minute, Silver every refresh)
COMPACT_TABLES = ["bronze.trips", ddl.SILVER_TRIPS, DEMAND_FORECAST]
# Snapshots accumulate on every table that gets rewritten
EXPIRE_TABLES = (
    ["bronze.trips", "bronze.taxi_zones"]
    + [ddl.SILVER_TRIPS, ddl.SILVER_TRIPS_QUARANTINE, ddl.SILVER_TAXI_ZONES]
    + [ddl.PIPELINE_WATERMARKS]
    + list(ddl.GOLD_DIMS)
    + list(ddl.GOLD_MARTS)
    + [DEMAND_FORECAST]
)

TARGET_FILE_BYTES = 128 * 1024 * 1024
# Only rewrite a partition once it has at least this many small files
MIN_INPUT_FILES = 5
SNAPSHOT_RETENTION_DAYS = 3
# Always keep a few recent snapshots for time travel / rollback, whatever their age
RETAIN_LAST_SNAPSHOTS = 20
# Files younger than this may belong to a commit in progress: never delete them
ORPHAN_MIN_AGE_DAYS = 3


def _ts(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%d %H:%M:%S")


def rewrite_data_files_sql(table: str) -> str:
    return (
        f"CALL {CATALOG}.system.rewrite_data_files("
        f"table => '{table}', "
        f"options => map('target-file-size-bytes', '{TARGET_FILE_BYTES}', "
        f"'min-input-files', '{MIN_INPUT_FILES}'))"
    )


def rewrite_manifests_sql(table: str) -> str:
    return f"CALL {CATALOG}.system.rewrite_manifests(table => '{table}')"


def expire_snapshots_sql(table: str, now: datetime) -> str:
    cutoff = now - timedelta(days=SNAPSHOT_RETENTION_DAYS)
    return (
        f"CALL {CATALOG}.system.expire_snapshots("
        f"table => '{table}', "
        f"older_than => TIMESTAMP '{_ts(cutoff)}', "
        f"retain_last => {RETAIN_LAST_SNAPSHOTS})"
    )


def remove_orphan_files_sql(table: str, now: datetime) -> str:
    cutoff = now - timedelta(days=ORPHAN_MIN_AGE_DAYS)
    # prefix_listing lists files through S3FileIO (no Hadoop S3 filesystem in the image)
    return (
        f"CALL {CATALOG}.system.remove_orphan_files("
        f"table => '{table}', "
        f"older_than => TIMESTAMP '{_ts(cutoff)}', "
        f"prefix_listing => true)"
    )


def maintenance_statements(now: datetime) -> List[str]:
    """Ordered plan: compact first, then drop the snapshots/files compaction made obsolete."""
    statements = []
    for table in COMPACT_TABLES:
        statements += [rewrite_data_files_sql(table), rewrite_manifests_sql(table)]
    statements += [expire_snapshots_sql(table, now) for table in EXPIRE_TABLES]
    statements += [remove_orphan_files_sql(table, now) for table in EXPIRE_TABLES]
    return statements


def run(spark: SparkSession, full_refresh: bool = False, now: Optional[datetime] = None) -> None:
    del full_refresh  # not applicable; accepted for a uniform job interface
    # Session time zone is UTC (see common/spark.py), so cutoffs are expressed in UTC
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    existing = {t for t in EXPIRE_TABLES if spark.catalog.tableExists(f"{CATALOG}.{t}")}
    for statement in maintenance_statements(now):
        table = statement.split("table => '", 1)[1].split("'", 1)[0]
        if table not in existing:
            log.info("Skip %s (table does not exist)", table)
            continue
        result = spark.sql(statement).collect()
        log.info("%s -> %s", statement.split("(", 1)[0], result[0].asDict() if result else {})
