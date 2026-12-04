"""Retrain the zone demand model when enough new data has arrived.

Checks every hour, but trains only when Gold holds at least a week of hours the
champion has never seen (the simulator replays 60x faster than real time, so the
cadence follows the data, not the clock). Runs without new data end as "skipped".
The new version is registered as `challenger`; it becomes `champion` only if it beats
both the champion and the best baseline on that unseen week (see
demand-forecast/src/demand_forecast/retrain.py).
"""

from datetime import datetime, timedelta

from airflow.sdk import DAG, Param
from common import DEFAULT_ARGS, demand_task

with DAG(
    dag_id="demand_model_retrain",
    description="Retrain the demand model on Gold, promote it only if it is better",
    # Off the lakehouse_refresh slots (:00 / :30): both use the one-slot heavy-job pool
    schedule="15 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"force": Param(False, type="boolean", description="Train even without a week of new data")},
    tags=["ml", "demand"],
):
    demand_task(
        "retrain",
        "train{{ ' --force' if params.force else '' }}",
        # Two LightGBM fits on up to a year of zone x hour rows
        execution_timeout=timedelta(hours=2),
    )
