"""Incremental reads driven by Iceberg snapshots instead of Kafka offsets.

A job remembers the last snapshot of its source table that it fully processed
(table `silver.pipeline_watermarks`). The next run reads only the rows appended after
that snapshot, using Iceberg's incremental scan (start exclusive, end inclusive).

Why not Kafka offsets: they restart at 0 when the Kafka cluster is rebuilt and only
grow within one partition, so "max offset seen" silently skips data in both cases.
Snapshot ids belong to the Iceberg table itself and survive any change upstream.

The watermark is saved after the job's own writes. If the job dies in between, the
next run re-reads the same rows; the Silver merge is idempotent, so that is safe.
"""

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Collection, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse_jobs import ddl
from lakehouse_jobs.common.spark import CATALOG

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Snapshot:
    snapshot_id: int
    committed_at: datetime


def current_snapshot(spark: SparkSession, table: str) -> Optional[Snapshot]:
    """Current snapshot of `table`, or None if the table does not exist or is empty."""
    if not spark.catalog.tableExists(f"{CATALOG}.{table}"):
        return None
    latest = (
        spark.table(f"{CATALOG}.{table}.history")
        .filter("is_current_ancestor")
        .orderBy(F.col("made_current_at").desc())
        .select("snapshot_id", "made_current_at")
        .first()
    )
    return Snapshot(latest["snapshot_id"], latest["made_current_at"]) if latest else None


def _current_ancestors(spark: SparkSession, table: str) -> set:
    """Snapshot ids in the current lineage of `table` (expired ones are gone)."""
    rows = (
        spark.table(f"{CATALOG}.{table}.history")
        .filter("is_current_ancestor")
        .select("snapshot_id")
        .collect()
    )
    return {r["snapshot_id"] for r in rows}


def resolve_start(watermark: Optional[int], ancestors: Collection[int]) -> Optional[int]:
    """Snapshot to read after, or None to read the whole table.

    The saved snapshot can only be used while it is still in the table's current
    lineage. Snapshot expiry (maintenance keeps 3 days) or a table rollback removes it;
    then only a full read is guaranteed not to miss rows.
    """
    if watermark is None:
        return None
    if watermark not in ancestors:
        log.warning(
            "Watermark snapshot %s is no longer in the source history (expired or rolled "
            "back): reprocessing the whole table",
            watermark,
        )
        return None
    return watermark


def read_watermark(spark: SparkSession, job: str, source_table: str) -> Optional[int]:
    row = (
        spark.table(ddl.PIPELINE_WATERMARKS)
        .filter((F.col("job") == job) & (F.col("source_table") == source_table))
        .select("snapshot_id")
        .first()
    )
    return row["snapshot_id"] if row else None


def start_snapshot(
    spark: SparkSession, job: str, source_table: str, full_refresh: bool
) -> Optional[int]:
    """Where this run starts reading `source_table` (None = whole table)."""
    if full_refresh:
        return None
    return resolve_start(
        read_watermark(spark, job, source_table), _current_ancestors(spark, source_table)
    )


def read_increment(
    spark: SparkSession, table: str, start: Optional[int], end: Snapshot
) -> DataFrame:
    """Rows appended to `table` after snapshot `start`, up to and including `end`.

    Pinning `end` keeps the read and the saved watermark consistent while the sink keeps
    committing. Only append snapshots carry new rows: compaction (replace) is skipped.
    """
    reader = spark.read.format("iceberg")
    if start is None:
        reader = reader.option("snapshot-id", str(end.snapshot_id))
    else:
        reader = reader.option("start-snapshot-id", str(start)).option(
            "end-snapshot-id", str(end.snapshot_id)
        )
    return reader.load(f"{CATALOG}.{table}")


def save_watermark(spark: SparkSession, job: str, source_table: str, end: Snapshot) -> None:
    row = spark.createDataFrame(
        [(job, source_table, end.snapshot_id, end.committed_at)],
        "job STRING, source_table STRING, snapshot_id BIGINT, snapshot_committed_at TIMESTAMP",
    ).withColumn("updated_at", F.current_timestamp())
    # The table is partitioned by job: this replaces exactly this job's partition
    row.writeTo(ddl.PIPELINE_WATERMARKS).overwrite(F.col("job") == job)
