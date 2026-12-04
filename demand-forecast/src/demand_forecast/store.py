"""The forecast table in the lakehouse: ml.demand_forecast (Iceberg).

Trino is read-only on the lakehouse catalog, so the job writes with pyiceberg through
the same Lakekeeper REST catalog and S3 credentials as the Spark jobs. Superset and any
consumer read the table through Trino like every other table.

One row per (zone, origin, horizon). Timestamps are NYC wall-clock time without a time
zone, the same convention as Silver/Gold; created_at is a real instant (UTC).
"""

from __future__ import annotations

import os
import warnings
from datetime import datetime

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import MonthTransform
from pyiceberg.types import (
    DoubleType,
    IntegerType,
    NestedField,
    StringType,
    TimestampType,
    TimestamptzType,
)

NAMESPACE = "ml"
TABLE = f"{NAMESPACE}.demand_forecast"

SCHEMA = Schema(
    NestedField(1, "zone", IntegerType(), required=True, doc="Pickup zone (taxi zone id)"),
    NestedField(
        2, "origin", TimestampType(), required=True,
        doc="Forecast made at the start of this hour, knowing every hour before it",
    ),
    NestedField(3, "horizon", IntegerType(), required=True, doc="1..6: target = origin + h - 1"),
    NestedField(4, "target_hour", TimestampType(), required=True, doc="Hour being forecast"),
    NestedField(5, "forecast", DoubleType(), required=True, doc="Expected valid pickups"),
    NestedField(6, "model_name", StringType(), required=True),
    NestedField(7, "model_version", StringType(), required=True, doc="MLflow registry version"),
    NestedField(8, "created_at", TimestamptzType(), required=True),
)  # fmt: skip
# ~38k rows a day: monthly partitions keep files reasonably sized; daily maintenance
# compacts the small files each run adds
PARTITION_SPEC = PartitionSpec(
    PartitionField(source_id=2, field_id=1000, transform=MonthTransform(), name="origin_month")
)


def connect() -> Catalog:
    """The lakehouse catalog, configured like the Spark jobs (common/spark.py).

    Settings from the environment: ICEBERG_REST_URI, LAKEHOUSE_WAREHOUSE and the
    standard AWS_* credentials (the job's own S3 access, not catalog-vended).
    """
    return load_catalog(
        "lakehouse",
        **{
            "type": "rest",
            "uri": os.environ.get("ICEBERG_REST_URI", "http://lakekeeper:8181/catalog"),
            "warehouse": os.environ.get("LAKEHOUSE_WAREHOUSE", "lakehouse"),
            "header.X-Iceberg-Access-Delegation": "client-managed",
            "s3.region": os.environ["AWS_REGION"],
            "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
            "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
        },
    )


def ensure_table(catalog: Catalog) -> Table:
    catalog.create_namespace_if_not_exists(NAMESPACE)
    return catalog.create_table_if_not_exists(
        TABLE,
        schema=SCHEMA,
        partition_spec=PARTITION_SPEC,
        properties={"write.parquet.compression-codec": "zstd", "owner": "demand-forecast"},
    )


def _origin_range(start: datetime, end: datetime):
    return And(
        GreaterThanOrEqual("origin", start.isoformat()),
        LessThanOrEqual("origin", end.isoformat()),
    )


def last_origin(table: Table, since: datetime) -> datetime | None:
    """Newest origin already in the table, looking no further back than `since`."""
    origins = table.scan(
        row_filter=GreaterThanOrEqual("origin", since.isoformat()), selected_fields=("origin",)
    ).to_arrow()["origin"]
    return pc.max(origins).as_py() if len(origins) else None


def write(table: Table, rows: pa.Table, start: datetime, end: datetime) -> None:
    """Replace the forecasts for origins in [start, end] with `rows`, in one commit.

    Re-running a range (a retry, a rescore) replaces it instead of adding duplicates.
    """
    with warnings.catch_warnings():
        # The usual case: the range is new, so there is nothing to replace
        warnings.filterwarnings("ignore", "Delete operation did not match any records")
        table.overwrite(
            rows.cast(table.schema().as_arrow()), overwrite_filter=_origin_range(start, end)
        )
