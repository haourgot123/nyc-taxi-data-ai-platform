"""Refresh Silver and Gold from Bronze every 30 minutes, then check data quality."""

from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLCheckOperator
from airflow.sdk import DAG, Param
from common import DEFAULT_ARGS, spark_task

TRINO_CONN = "trino_lakehouse"
# Appends --full-refresh when the DAG is triggered with {"full_refresh": true}
FULL_REFRESH = "{{ ' --full-refresh' if params.full_refresh else '' }}"

# Each check returns one row; the task fails if any value is false or NULL.
# Empty tables (fresh start, before the first Bronze commit) must pass, so
# aggregates that return NULL on no rows are coalesced
QUALITY_CHECKS = {
    # Gold daily KPI totals must match the real (non-refund) trips in Silver
    "gold_matches_silver": """
        SELECT
          coalesce((SELECT sum(trip_count) FROM gold.mart_kpi_daily), 0)
          = (SELECT count(*) FROM silver.trips WHERE NOT is_adjustment)
    """,
    # The upsert must never duplicate a trip
    "silver_unique_trip_id": """
        SELECT count(*) = count(DISTINCT trip_id) FROM silver.trips
    """,
    # A spike of rejected rows means bad source data or a broken quality rule.
    # No rows at all counts as a 0% rate
    "quarantine_rate_below_1pct": """
        SELECT coalesce(CAST(q AS DOUBLE) / NULLIF(q + s, 0), 0) < 0.01
        FROM (
          SELECT (SELECT count(*) FROM silver.trips_quarantine) AS q,
                 (SELECT count(*) FROM silver.trips) AS s
        )
    """,
}

with DAG(
    dag_id="lakehouse_refresh",
    description="Bronze -> Silver -> Gold, then data quality checks (Trino)",
    schedule="*/30 * * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"full_refresh": Param(False, type="boolean", description="Ignore watermarks")},
    tags=["lakehouse", "spark"],
):
    bronze_to_silver = spark_task("bronze_to_silver", "bronze_to_silver" + FULL_REFRESH)
    silver_to_gold = spark_task("silver_to_gold", "silver_to_gold" + FULL_REFRESH)
    checks = [
        SQLCheckOperator(task_id=f"check_{name}", conn_id=TRINO_CONN, sql=sql)
        for name, sql in QUALITY_CHECKS.items()
    ]

    bronze_to_silver >> silver_to_gold >> checks
