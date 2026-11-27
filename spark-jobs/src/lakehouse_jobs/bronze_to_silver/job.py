"""Bronze -> Silver: dedup CDC events, clean, enrich and upsert into silver tables.

Upserts use the DataFrame API only: the affected days of silver.trips are read, merged
with the batch in memory (`apply_changes`) and written back with
`writeTo().overwrite(<those days>)`, which replaces exactly those partitions.
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse_jobs import ddl
from lakehouse_jobs.bronze_to_silver import transforms as T

log = logging.getLogger(__name__)

BRONZE_TRIPS = "bronze.trips"
BRONZE_TAXI_ZONES = "bronze.taxi_zones"


def _watermark(spark: SparkSession):
    """Highest Bronze offset already handled, derived from the Silver data itself.

    Rejected rows count too, otherwise they would be re-read on every run. If the last
    events were deletes their offset is not stored, so they are simply re-applied (no-op).
    """
    offsets = (
        spark.table(ddl.SILVER_TRIPS)
        .select("_bronze_offset")
        .unionByName(spark.table(ddl.SILVER_TRIPS_QUARANTINE).select("_bronze_offset"))
    )
    return offsets.agg(F.max("_bronze_offset")).first()[0]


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
    """Append rejected rows not recorded yet, so re-runs do not duplicate them."""
    quarantine = spark.table(ddl.SILVER_TRIPS_QUARANTINE)
    new_rows = rejected.select(*quarantine.columns).join(
        quarantine.select("trip_id", "_bronze_offset"),
        ["trip_id", "_bronze_offset"],
        "left_anti",
    )
    new_rows.writeTo(ddl.SILVER_TRIPS_QUARANTINE).append()


def run(spark: SparkSession, full_refresh: bool = False) -> None:
    ddl.ensure_tables(spark)
    _refresh_zones(spark)

    watermark = None if full_refresh else _watermark(spark)
    bronze = spark.table(BRONZE_TRIPS)
    if watermark is not None:
        # Iceberg prunes data files using min/max stats of _cdc.offset
        bronze = bronze.filter(F.col("_cdc.offset") > watermark)
    log.info("Reading %s after offset %s", BRONZE_TRIPS, watermark)

    batch = T.standardize_trips(T.latest_per_key(bronze, "trip_id")).cache()
    max_offset = batch.agg(F.max("_bronze_offset")).first()[0]
    if max_offset is None:
        log.info("No new Bronze events, nothing to do")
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

    ops = {r["_cdc_op"]: r["count"] for r in batch.groupBy("_cdc_op").count().collect()}
    log.info(
        "Processed batch up to offset %s: events by op=%s, rejected=%s",
        max_offset,
        ops,
        rejected.count(),
    )
    rejected.unpersist()
    batch.unpersist()
