"""Bronze -> Silver: dedup CDC events, clean, enrich and upsert into silver tables.

Each run reads only the Bronze rows appended since the last processed Bronze snapshot
(see common/watermark.py), so it does not depend on Kafka offsets.

Upserts use the DataFrame API only: the affected days of silver.trips are read, merged
with the batch in memory (`apply_changes`) and written back with
`writeTo().overwrite(<those days>)`, which replaces exactly those partitions.
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse_jobs import ddl
from lakehouse_jobs.bronze_to_silver import transforms as T
from lakehouse_jobs.common import watermark

log = logging.getLogger(__name__)

JOB = "bronze_to_silver"
BRONZE_TRIPS = "bronze.trips"
BRONZE_TAXI_ZONES = "bronze.taxi_zones"


def _refresh_zones(spark: SparkSession) -> None:
    """Rebuild silver.taxi_zones from the latest Bronze event per location (265 rows)."""
    latest = T.latest_per_key(spark.table(BRONZE_TAXI_ZONES), "location_id")
    zones = latest.filter(F.col("_cdc.op") != "D").select(
        "location_id",
        "borough",
        "zone",
        "service_zone",
        F.col("_cdc.offset").alias("_bronze_offset"),
        F.current_timestamp().alias("_processed_at"),
    )
    # Unpartitioned table: overwrite everything with the current state
    zones.writeTo(ddl.SILVER_TAXI_ZONES).overwrite(F.lit(True))


def _upsert_trips(spark: SparkSession, upserts: DataFrame, deletes: DataFrame) -> None:
    silver = spark.table(ddl.SILVER_TRIPS)
    columns = silver.columns

    # Days to rewrite: days of the new versions + days where changed trips live today
    # (an update can move a trip to another day; a delete only knows the trip_id)
    changed_keys = upserts.select("trip_id").unionByName(deletes.select("trip_id"))
    existing_days = silver.join(changed_keys, "trip_id", "left_semi").select("pickup_datetime")
    days = [
        r["d"]
        for r in upserts.select("pickup_datetime")
        .unionByName(existing_days)
        .select(F.to_date("pickup_datetime").alias("d"))
        .distinct()
        .collect()
    ]
    if not days:
        return
    ranges = T.day_ranges(days)
    day_filter = T.in_day_ranges("pickup_datetime", ranges)

    current = silver.filter(day_filter)
    merged = T.apply_changes(current, upserts, deletes, columns)
    # Replaces every row in those days (also empties a day whose trips were all deleted)
    merged.writeTo(ddl.SILVER_TRIPS).overwrite(day_filter)
    log.info("Rewrote %d day(s) of %s in %d range(s)", len(days), ddl.SILVER_TRIPS, len(ranges))


def _append_quarantine(spark: SparkSession, rejected: DataFrame) -> None:
    """Append rejected rows not recorded yet, so re-runs do not duplicate them.

    An event is identified by trip + capture time + offset: the offset alone repeats
    after a Kafka rebuild.
    """
    event_key = ["trip_id", "_bronze_ts", "_bronze_offset"]
    quarantine = spark.table(ddl.SILVER_TRIPS_QUARANTINE)
    new_rows = rejected.select(*quarantine.columns).join(
        quarantine.select(*event_key), event_key, "left_anti"
    )
    new_rows.writeTo(ddl.SILVER_TRIPS_QUARANTINE).append()


def run(spark: SparkSession, full_refresh: bool = False) -> None:
    ddl.ensure_tables(spark)
    _refresh_zones(spark)

    end = watermark.current_snapshot(spark, BRONZE_TRIPS)
    if end is None:
        log.info("%s has no data yet, nothing to do", BRONZE_TRIPS)
        return
    start = watermark.start_snapshot(spark, JOB, BRONZE_TRIPS, full_refresh)
    if start == end.snapshot_id:
        log.info("No new %s snapshot since %s, nothing to do", BRONZE_TRIPS, start)
        return
    log.info(
        "Reading %s after snapshot %s up to %s (committed %s)",
        BRONZE_TRIPS,
        start if start is not None else "<none: whole table>",
        end.snapshot_id,
        end.committed_at,
    )
    bronze = watermark.read_increment(spark, BRONZE_TRIPS, start, end)

    batch = T.standardize_trips(T.latest_per_key(bronze, "trip_id")).cache()
    if batch.isEmpty():
        # Only compaction snapshots since last time: no new rows, just move the bookmark
        log.info("No new Bronze events, moving the watermark to %s", end.snapshot_id)
        watermark.save_watermark(spark, JOB, BRONZE_TRIPS, end)
        batch.unpersist()
        return

    valid, rejected, deletes = T.split_valid_rejected(batch)
    processed_at = F.current_timestamp()
    upserts = T.enrich_trips(valid, spark.table(ddl.SILVER_TAXI_ZONES)).withColumn(
        "_processed_at", processed_at
    )
    rejected = rejected.withColumn("_processed_at", processed_at).cache()

    _upsert_trips(spark, upserts, deletes)
    _append_quarantine(spark, rejected)
    # Last, after every write: a crash before this line re-reads the same rows next time,
    # which the idempotent merge and the quarantine dedup absorb
    watermark.save_watermark(spark, JOB, BRONZE_TRIPS, end)

    ops = {r["_cdc_op"]: r["count"] for r in batch.groupBy("_cdc_op").count().collect()}
    log.info(
        "Processed Bronze up to snapshot %s: events by op=%s, rejected=%s",
        end.snapshot_id,
        ops,
        rejected.count(),
    )
    rejected.unpersist()
    batch.unpersist()
