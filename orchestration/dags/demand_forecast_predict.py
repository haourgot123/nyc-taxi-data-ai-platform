"""Forecast pickups per zone for the next 1-6 hours after every Gold refresh.

Triggered by the GOLD_DEMAND asset, which lakehouse_refresh updates once Gold has
passed its quality checks. Each run scores, with the current champion, every origin
hour not forecast yet and appends them to the Iceberg table ml.demand_forecast (read
it through Trino / Superset). A run with nothing new ends as "skipped". See
demand-forecast/src/demand_forecast/predict.py.
"""

from datetime import datetime, timedelta

from airflow.sdk import DAG
from common import DEFAULT_ARGS, GOLD_DEMAND, demand_task

with DAG(
    dag_id="demand_forecast_predict",
    description="Batch-score the demand model into ml.demand_forecast after each Gold refresh",
    schedule=[GOLD_DEMAND],
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ml", "demand"],
):
    demand_task(
        "predict",
        "predict",
        writes_lakehouse=True,
        # A week of backfill is ~265k rows: minutes at most
        execution_timeout=timedelta(minutes=20),
    )
