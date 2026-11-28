"""Silver -> Gold: refresh dimensions, then recompute the marts for the days that changed."""

import logging
from datetime import date, timedelta
from typing import List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse_jobs import ddl
from lakehouse_jobs.silver_to_gold import dims, marts

log = logging.getLogger(__name__)


def _watermark(spark: SparkSession):
    """Newest Silver `_processed_at` already reflected in Gold (stored per day in the KPI mart)."""
    return spark.table(ddl.GOLD_KPI_DAILY).agg(F.max("_silver_processed_at")).first()[0]


def _refresh_dims(spark: SparkSession, trips: DataFrame) -> None:
    zones = spark.table(ddl.SILVER_TAXI_ZONES)
    dims.build_dim_zone(
        zones, dims.load_zone_centroids(spark), dims.load_zone_boundaries(spark)
    ).writeTo(ddl.GOLD_DIM_ZONE).overwrite(F.lit(True))

    bounds = trips.agg(
        F.min(F.to_date("pickup_datetime")).alias("lo"),
        F.max(F.to_date("pickup_datetime")).alias("hi"),
    ).first()
    if bounds["lo"] is not None:
        # Calendar runs to the end of the latest year so dashboards can show full years
        end = date(bounds["hi"].year, 12, 31)
        dims.build_dim_date(spark, bounds["lo"], end).writeTo(ddl.GOLD_DIM_DATE).overwrite(
            F.lit(True)
        )


def _changed_days(spark: SparkSession, full_refresh: bool) -> List[date]:
    trips = spark.table(ddl.SILVER_TRIPS)
    quarantine = spark.table(ddl.SILVER_TRIPS_QUARANTINE)
    # Changes = new/updated trips and newly rejected rows (they feed quality counts)
    changes = trips.select("pickup_datetime", "_processed_at").unionByName(
        quarantine.select("pickup_datetime", "_processed_at")
    )
    watermark = None if full_refresh else _watermark(spark)
    if watermark is not None:
        changes = changes.filter(F.col("_processed_at") > F.lit(watermark))
    changed = {
        r["d"] for r in changes.select(F.to_date("pickup_datetime").alias("d")).distinct().collect()
    }
    # A trip picked up on day D can be dropped off on D+1: recompute D+1 too so the
    # dropoff counts of the demand mart stay correct
    return sorted(changed | {d + timedelta(days=1) for d in changed})


def run(spark: SparkSession, full_refresh: bool = False) -> None:
    ddl.ensure_tables(spark)
    trips = spark.table(ddl.SILVER_TRIPS)
    quarantine = spark.table(ddl.SILVER_TRIPS_QUARANTINE)
    zones = spark.table(ddl.SILVER_TAXI_ZONES)
    _refresh_dims(spark, trips)

    days = _changed_days(spark, full_refresh)
    if not days:
        log.info("No Silver changes, nothing to do")
        return
    log.info("Recomputing %d day(s): %s .. %s", len(days), days[0], days[-1])

    # Recompute whole days (not just new rows) so aggregates stay correct after updates
    in_days = F.col("trip_date").isin(days)
    day_trips = marts.with_time_attrs(trips).filter(in_days).cache()
    day_quarantine = marts.with_time_attrs(quarantine).filter(in_days)
    # Demand mart also needs the previous day's trips (dropoffs after midnight)
    window_days = sorted(set(days) | {d - timedelta(days=1) for d in days})
    demand_trips = marts.with_time_attrs(trips).filter(F.col("trip_date").isin(window_days))

    lineage = (
        day_trips.select("trip_date", "_processed_at")
        .unionByName(day_quarantine.select("trip_date", "_processed_at"))
        .groupBy("trip_date")
        .agg(F.max("_processed_at").alias("_silver_processed_at"))
    )
    outputs = {
        ddl.GOLD_KPI_DAILY: marts.kpi_daily(day_trips, day_quarantine).join(
            lineage, "trip_date", "left"
        ),
        ddl.GOLD_DEMAND_ZONE_HOURLY: marts.demand_zone_hourly(demand_trips, zones).filter(in_days),
        ddl.GOLD_OD_FLOWS_DAILY: marts.od_flows_daily(day_trips),
        ddl.GOLD_REVENUE_BREAKDOWN_DAILY: marts.revenue_breakdown_daily(day_trips),
        ddl.GOLD_TRIP_EFFICIENCY_HOURLY: marts.trip_efficiency_hourly(day_trips),
        ddl.GOLD_AIRPORT_HOURLY: marts.airport_hourly(day_trips),
        ddl.GOLD_TIPS_PAYMENT_DAILY: marts.tips_payment_daily(day_trips),
        ddl.GOLD_VENDOR_DAILY: marts.vendor_daily(day_trips),
        ddl.GOLD_DATA_QUALITY_DAILY: marts.data_quality_daily(day_quarantine),
    }
    for table, df in outputs.items():
        # Replace exactly the recomputed trip_date partitions
        df.select(*ddl.GOLD_MARTS[table].fieldNames()).writeTo(table).overwrite(in_days)
        log.info("Rewrote %d day(s) of %s", len(days), table)
    day_trips.unpersist()
