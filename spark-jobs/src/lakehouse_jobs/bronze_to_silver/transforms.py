"""Pure DataFrame transformations for Bronze -> Silver (no I/O, unit-testable)."""

from datetime import date, timedelta
from functools import reduce
from typing import Iterable, List, Tuple

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from lakehouse_jobs.ddl import MONEY_COLUMNS

# TLC data dictionary (yellow taxi)
PAYMENT_TYPES = {
    0: "Flex Fare",
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
}

MAX_DURATION_MIN = 24 * 60
# Faster than this on NYC roads means a broken odometer/GPS reading, not a real trip.
# A speed rule (instead of a distance cap) keeps genuine long-distance trips.
MAX_SPEED_MPH = 80
VALID_LOCATION_RANGE = (1, 265)


# Event order for one key: Debezium's capture time first, Kafka offset only to break a
# tie within the same millisecond. The offset alone is not enough: it restarts at 0 when
# the Kafka cluster is rebuilt, so a newer event could look older than a stored one.
# Debezium reads the WAL in commit order, so capture time follows the source order.
# (Column names, not Column objects: those need an active SparkContext at import time.)
BRONZE_EVENT_ORDER = ["_cdc.ts", "_cdc.offset"]
SILVER_EVENT_ORDER = ["_bronze_ts", "_bronze_offset"]


def _newest_first(columns: List[str]) -> List[Column]:
    return [F.col(c).desc() for c in columns]


def latest_per_key(df: DataFrame, key: str) -> DataFrame:
    """Keep only the newest CDC event per key (see BRONZE_EVENT_ORDER).

    Within one batch a row may have been inserted and then updated; only the final
    state should reach Silver.
    """
    w = Window.partitionBy(key).orderBy(*_newest_first(BRONZE_EVENT_ORDER))
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def standardize_trips(df: DataFrame) -> DataFrame:
    """Flatten CDC metadata and cast Bronze columns to Silver types."""
    # Duration is computed from the original timestamps (epoch seconds) before
    # converting to timestamp_ntz, which cannot be cast to numbers
    duration_min = F.round(
        (F.col("dropoff_datetime").cast("long") - F.col("pickup_datetime").cast("long")) / 60.0,
        2,
    )
    return df.select(
        "trip_id",
        "vendor_id",
        # Session time zone is UTC, so the NYC wall-clock value is preserved
        F.col("pickup_datetime").cast("timestamp_ntz").alias("pickup_datetime"),
        F.col("dropoff_datetime").cast("timestamp_ntz").alias("dropoff_datetime"),
        duration_min.alias("trip_duration_min"),
        "passenger_count",
        "trip_distance",
        "ratecode_id",
        F.when(F.col("store_and_fwd_flag") == "Y", True)
        .when(F.col("store_and_fwd_flag") == "N", False)
        .alias("store_and_fwd"),
        "pu_location_id",
        "do_location_id",
        "payment_type",
        *[F.col(c).cast("decimal(10,2)").alias(c) for c in MONEY_COLUMNS],
        # Negative amounts are refunds/voids that cancel an earlier charge: they are kept
        # (so revenue can be netted) but flagged so trip counts can exclude them
        F.coalesce((F.col("fare_amount") < 0) | (F.col("total_amount") < 0), F.lit(False)).alias(
            "is_adjustment"
        ),
        F.col("_cdc.op").alias("_cdc_op"),
        F.col("_cdc.offset").alias("_bronze_offset"),
        F.col("_cdc.ts").alias("_bronze_ts"),
    )


def _location_invalid(col: str):
    low, high = VALID_LOCATION_RANGE
    return ~F.col(col).between(low, high)


def add_reject_reasons(df: DataFrame) -> DataFrame:
    """Attach `reject_reasons`: one entry per failed quality rule (empty when valid).

    A null in a checked column does not fail the rule; it only fails when the value is
    present and out of range.
    """
    # Average speed; null when the duration is not positive (covered by its own rule)
    speed_mph = F.col("trip_distance") / F.when(
        F.col("trip_duration_min") > 0, F.col("trip_duration_min") / 60.0
    )
    rules = {
        "dropoff_not_after_pickup": F.col("dropoff_datetime") <= F.col("pickup_datetime"),
        "duration_over_24h": F.col("trip_duration_min") > MAX_DURATION_MIN,
        "negative_distance": F.col("trip_distance") < 0,
        "speed_over_80mph": speed_mph > MAX_SPEED_MPH,
        "invalid_passenger_count": ~F.col("passenger_count").between(0, 9),
        "unknown_pickup_location": _location_invalid("pu_location_id"),
        "unknown_dropoff_location": _location_invalid("do_location_id"),
    }
    reasons = F.array(*[F.when(cond, F.lit(name)) for name, cond in rules.items()])
    return df.withColumn("reject_reasons", F.filter(reasons, lambda r: r.isNotNull()))


def split_valid_rejected(df: DataFrame) -> Tuple[DataFrame, DataFrame, DataFrame]:
    """Split standardized trips into (valid upserts, rejected, deletes).

    Delete events carry no row data to validate, so they bypass the quality rules.
    """
    deletes = df.filter(F.col("_cdc_op") == "D").select(
        "trip_id", "_cdc_op", "_bronze_offset", "_bronze_ts"
    )
    checked = add_reject_reasons(df.filter(F.col("_cdc_op") != "D"))
    valid = checked.filter(F.size("reject_reasons") == 0).drop("reject_reasons")
    rejected = checked.filter(F.size("reject_reasons") > 0)
    return valid, rejected, deletes


def enrich_trips(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Add pickup/dropoff borough and zone names, plus the payment type label."""
    zone_cols = zones.select("location_id", "borough", "zone", "service_zone")
    pu = zone_cols.select(
        F.col("location_id").alias("pu_location_id"),
        F.col("borough").alias("pu_borough"),
        F.col("zone").alias("pu_zone"),
        F.col("service_zone").alias("pu_service_zone"),
    )
    do = zone_cols.select(
        F.col("location_id").alias("do_location_id"),
        F.col("borough").alias("do_borough"),
        F.col("zone").alias("do_zone"),
        F.col("service_zone").alias("do_service_zone"),
    )
    payment_map = F.create_map(*[F.lit(x) for kv in PAYMENT_TYPES.items() for x in kv])
    # Zones are tiny (265 rows): broadcast to avoid shuffling the trips
    return (
        trips.join(F.broadcast(pu), "pu_location_id", "left")
        .join(F.broadcast(do), "do_location_id", "left")
        .withColumn("payment_type_desc", payment_map[F.col("payment_type")])
    )


def apply_changes(
    current: DataFrame, upserts: DataFrame, deletes: DataFrame, columns: List[str]
) -> DataFrame:
    """Merge CDC changes into the current rows of the affected partitions (DataFrame upsert).

    For each trip_id the newest version (SILVER_EVENT_ORDER) wins, whether it is the
    stored row, a newer upsert or a delete. Winning deletes are dropped. Because stale
    events lose against what is already stored, re-applying a batch is a no-op.
    """
    candidates = (
        current.select(*columns)
        .withColumn("_cdc_op", F.lit(None).cast("string"))
        .unionByName(upserts.select(*columns, "_cdc_op"))
        .unionByName(deletes, allowMissingColumns=True)
    )
    w = Window.partitionBy("trip_id").orderBy(*_newest_first(SILVER_EVENT_ORDER))
    return (
        candidates.withColumn("_rn", F.row_number().over(w))
        .filter((F.col("_rn") == 1) & (F.coalesce(F.col("_cdc_op"), F.lit("")) != "D"))
        .select(*columns)
    )


def day_ranges(days: Iterable[date]) -> List[Tuple[date, date]]:
    """Collapse dates into half-open [start, end) ranges of consecutive days."""
    ranges: List[Tuple[date, date]] = []
    for day in sorted(set(days)):
        if ranges and ranges[-1][1] == day:
            ranges[-1] = (ranges[-1][0], day + timedelta(days=1))
        else:
            ranges.append((day, day + timedelta(days=1)))
    return ranges


def in_day_ranges(col: str, ranges: List[Tuple[date, date]]) -> Column:
    """Filter on a timestamp_ntz column that Iceberg can map onto days() partitions."""

    def ntz(d: date) -> Column:
        return F.lit(d.isoformat()).cast("timestamp_ntz")

    conditions = [(F.col(col) >= ntz(start)) & (F.col(col) < ntz(end)) for start, end in ranges]
    return reduce(lambda a, b: a | b, conditions)
