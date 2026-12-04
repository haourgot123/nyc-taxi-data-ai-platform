"""Shared helpers for the platform DAGs (imported, not a DAG itself)."""

import os
from datetime import timedelta

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import Asset

# One-slot pool (created by airflow-init) for every heavy job (Spark, model training):
# they run one at a time, which keeps memory bounded on one machine and avoids
# concurrent Iceberg commits on the same tables
SPARK_POOL = "spark"

# Updated by lakehouse_refresh once Gold is rebuilt and passed its quality checks;
# schedules the demand forecasts
GOLD_DEMAND = Asset("lakehouse://gold/mart_demand_zone_hourly")

# Exit code of the demand-forecast jobs when there is nothing to do: the task is skipped
DEMAND_NOTHING_TO_DO = 99

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def docker_task(
    task_id: str,
    image: str,
    command: str,
    environment: dict | None = None,
    private_environment: dict | None = None,
    **kwargs,
) -> DockerOperator:
    """Run `command` in a throwaway container of a repo-built image.

    The container joins the compose network, so it reaches the platform services by
    name (lakekeeper, trino, mlflow). `private_environment` is not rendered in the UI
    or the task logs, unlike `environment`: use it for credentials.
    """
    return DockerOperator(
        task_id=task_id,
        image=image,
        command=command,
        docker_url="unix://var/run/docker.sock",
        network_mode=os.environ["COMPOSE_NETWORK"],
        environment=environment or {},
        private_environment=private_environment or {},
        auto_remove="success",
        mount_tmp_dir=False,
        pool=SPARK_POOL,
        **kwargs,
    )


def _lakehouse_environment() -> dict:
    return {
        "ICEBERG_REST_URI": os.environ["ICEBERG_REST_URI"],
        "LAKEHOUSE_WAREHOUSE": os.environ["LAKEHOUSE_WAREHOUSE"],
    }


def _aws_credentials() -> dict:
    return {
        "AWS_ACCESS_KEY_ID": os.environ["AWS_ACCESS_KEY_ID"],
        "AWS_SECRET_ACCESS_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
        "AWS_REGION": os.environ["AWS_REGION"],
    }


def spark_task(task_id: str, command: str) -> DockerOperator:
    """Run one lakehouse job in a spark-jobs container ($SPARK_JOBS_IMAGE).

    Same image and entrypoint as `make spark-*`; `command` is the run-job.sh arguments
    (Jinja-templated, e.g. to append --full-refresh from DAG params).
    """
    return docker_task(
        task_id,
        image=os.environ["SPARK_JOBS_IMAGE"],
        command=command,
        environment={
            **_lakehouse_environment(),
            "SPARK_DRIVER_MEMORY": os.environ.get("SPARK_DRIVER_MEMORY", "1536m"),
        },
        private_environment=_aws_credentials(),
    )


def demand_task(task_id: str, command: str, *, writes_lakehouse: bool = False, **kwargs):
    """Run `demand-forecast <command>` in a $DEMAND_FORECAST_IMAGE container.

    Same image as `make demand-*`. Reads Gold through Trino and the model registry
    through MLflow; `writes_lakehouse` adds the Iceberg catalog and S3 credentials.
    Exit code 99 (nothing to do) marks the task skipped.
    """
    environment = {
        "TRINO_HOST": "trino",
        "TRINO_PORT": "8080",
        "TRINO_USER": "airflow-demand-forecast",
        "MLFLOW_TRACKING_URI": os.environ["MLFLOW_TRACKING_URI"],
    }
    if writes_lakehouse:
        environment |= _lakehouse_environment()
    return docker_task(
        task_id,
        image=os.environ["DEMAND_FORECAST_IMAGE"],
        command=command,
        environment=environment,
        private_environment=_aws_credentials() if writes_lakehouse else None,
        skip_on_exit_code=DEMAND_NOTHING_TO_DO,
        **kwargs,
    )
