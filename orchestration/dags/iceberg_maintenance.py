"""Daily Iceberg maintenance: compact small files, expire snapshots, delete orphan files.

The Kafka sink commits Bronze every minute and Silver/Gold are rewritten every 30
minutes, which leaves many small files and snapshots behind. Without this job queries
slow down and S3 storage keeps growing.
"""

from datetime import datetime

from airflow.sdk import DAG
from common import DEFAULT_ARGS, spark_task

with DAG(
    dag_id="iceberg_maintenance",
    description="rewrite_data_files, expire_snapshots, remove_orphan_files",
    # 03:00 UTC; shares the one-slot "spark" pool, so it never overlaps a refresh run
    schedule="0 3 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "spark", "maintenance"],
):
    spark_task("iceberg_maintenance", "maintenance")
