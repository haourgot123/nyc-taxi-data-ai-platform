"""Shared helpers for the lakehouse DAGs (imported, not a DAG itself)."""

import os
from datetime import timedelta

from airflow.providers.docker.operators.docker import DockerOperator

# One-slot pool (created by airflow-init): Spark jobs run one at a time, which keeps
# memory bounded and avoids concurrent Iceberg commits on the same tables
SPARK_POOL = "spark"

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def spark_task(task_id: str, command: str) -> DockerOperator:
    """Run one lakehouse job in a throwaway spark-jobs container ($SPARK_JOBS_IMAGE).

    Same image and entrypoint as `make spark-*`; `command` is the run-job.sh arguments
    (Jinja-templated, e.g. to append --full-refresh from DAG params).
    """
    return DockerOperator(
        task_id=task_id,
        image=os.environ["SPARK_JOBS_IMAGE"],
        command=command,
        docker_url="unix://var/run/docker.sock",
        # Join the compose network so the job reaches the catalog by name
        network_mode=os.environ["COMPOSE_NETWORK"],
        environment={
            "ICEBERG_REST_URI": os.environ["ICEBERG_REST_URI"],
            "LAKEHOUSE_WAREHOUSE": os.environ["LAKEHOUSE_WAREHOUSE"],
            "SPARK_DRIVER_MEMORY": os.environ.get("SPARK_DRIVER_MEMORY", "1536m"),
        },
        # Not rendered in the UI / task logs, unlike `environment`
        private_environment={
            "AWS_ACCESS_KEY_ID": os.environ["AWS_ACCESS_KEY_ID"],
            "AWS_SECRET_ACCESS_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
            "AWS_REGION": os.environ["AWS_REGION"],
        },
        auto_remove="success",
        mount_tmp_dir=False,
        pool=SPARK_POOL,
    )
