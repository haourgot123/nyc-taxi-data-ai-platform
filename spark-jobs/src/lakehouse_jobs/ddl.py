"""Silver and Gold table schemas, created with the DataFrameWriterV2 API."""

from typing import Sequence

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from lakehouse_jobs.common.spark import CATALOG

SILVER_TRIPS = "silver.trips"
SILVER_TRIPS_QUARANTINE = "silver.trips_quarantine"
SILVER_TAXI_ZONES = "silver.taxi_zones"
# Where each incremental job stopped reading its source (see common/watermark.py)
PIPELINE_WATERMARKS = "silver.pipeline_watermarks"
GOLD_DIM_ZONE = "gold.dim_zone"
GOLD_DIM_DATE = "gold.dim_date"
GOLD_KPI_DAILY = "gold.mart_kpi_daily"
GOLD_DEMAND_ZONE_HOURLY = "gold.mart_demand_zone_hourly"
GOLD_OD_FLOWS_DAILY = "gold.mart_od_flows_daily"
GOLD_REVENUE_BREAKDOWN_DAILY = "gold.mart_revenue_breakdown_daily"
GOLD_TRIP_EFFICIENCY_HOURLY = "gold.mart_trip_efficiency_hourly"
GOLD_AIRPORT_HOURLY = "gold.mart_airport_hourly"
GOLD_TIPS_PAYMENT_DAILY = "gold.mart_tips_payment_daily"
GOLD_VENDOR_DAILY = "gold.mart_vendor_daily"
GOLD_DATA_QUALITY_DAILY = "gold.mart_data_quality_daily"

_TABLE_PROPERTIES = {"format-version": "2", "write.parquet.compression-codec": "zstd"}

MONEY = T.DecimalType(10, 2)
MONEY_COLUMNS = [
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
]


def _fields(*specs) -> list:
    return [T.StructField(name, dtype) for name, dtype in specs]


_MONEY_FIELDS = _fields(*[(c, MONEY) for c in MONEY_COLUMNS])
_LINEAGE_FIELDS = _fields(
    ("_bronze_offset", T.LongType()),
    ("_bronze_ts", T.TimestampType()),
    ("_processed_at", T.TimestampType()),
)
_TRIP_CORE_FIELDS = _fields(
    ("trip_id", T.LongType()),
    ("vendor_id", T.IntegerType()),
    ("pickup_datetime", T.TimestampNTZType()),
    ("dropoff_datetime", T.TimestampNTZType()),
    ("trip_duration_min", T.DoubleType()),
    ("passenger_count", T.IntegerType()),
    ("trip_distance", T.DoubleType()),
    ("ratecode_id", T.IntegerType()),
    ("store_and_fwd", T.BooleanType()),
)

SILVER_TAXI_ZONES_SCHEMA = T.StructType(
    _fields(
        ("location_id", T.IntegerType()),
        ("borough", T.StringType()),
        ("zone", T.StringType()),
        ("service_zone", T.StringType()),
        ("_bronze_offset", T.LongType()),
        ("_processed_at", T.TimestampType()),
    )
)

SILVER_TRIPS_SCHEMA = T.StructType(
    _TRIP_CORE_FIELDS
    + _fields(
        ("pu_location_id", T.IntegerType()),
        ("pu_borough", T.StringType()),
        ("pu_zone", T.StringType()),
        ("pu_service_zone", T.StringType()),
        ("do_location_id", T.IntegerType()),
        ("do_borough", T.StringType()),
        ("do_zone", T.StringType()),
        ("do_service_zone", T.StringType()),
        ("payment_type", T.IntegerType()),
        ("payment_type_desc", T.StringType()),
    )
    + _MONEY_FIELDS
    # True for refund/void rows (negative amounts) that cancel an earlier charge
    + _fields(("is_adjustment", T.BooleanType()))
    + _LINEAGE_FIELDS
)

SILVER_TRIPS_QUARANTINE_SCHEMA = T.StructType(
    _TRIP_CORE_FIELDS
    + _fields(
        ("pu_location_id", T.IntegerType()),
        ("do_location_id", T.IntegerType()),
        ("payment_type", T.IntegerType()),
    )
    + _MONEY_FIELDS
    + _fields(("reject_reasons", T.ArrayType(T.StringType())))
    + _LINEAGE_FIELDS
)

# One row per (job, source table): the last source snapshot the job fully processed.
# Partitioned by job so each job overwrites only its own rows.
PIPELINE_WATERMARKS_SCHEMA = T.StructType(
    _fields(
        ("job", T.StringType()),
        ("source_table", T.StringType()),
        ("snapshot_id", T.LongType()),
        # When that source snapshot was committed: how fresh the job's output is
        ("snapshot_committed_at", T.TimestampType()),
        ("updated_at", T.TimestampType()),
    )
)

# ---------- Gold ----------
# Marts store additive measures only (sums and counts) so BI tools can roll them up to
# any period correctly; ratios such as averages are computed as SUM(x_sum) / SUM(count).
# Money sums are NET (refund rows included); counts, distance and duration only cover
# real trips (refund rows mirror an earlier trip and would double count).
_DAY = _fields(("trip_date", T.DateType()))
_HOUR = _fields(("trip_hour", T.IntegerType()))
_MONEY_SUM = T.DecimalType(16, 2)


def _sums(*names: str) -> list:
    return _fields(*[(name, _MONEY_SUM) for name in names])


def _longs(*names: str) -> list:
    return _fields(*[(name, T.LongType()) for name in names])


def _doubles(*names: str) -> list:
    return _fields(*[(name, T.DoubleType()) for name in names])


GOLD_DIM_ZONE_SCHEMA = T.StructType(
    _fields(
        ("location_id", T.IntegerType()),
        ("borough", T.StringType()),
        ("zone", T.StringType()),
        ("service_zone", T.StringType()),
        ("is_airport", T.BooleanType()),
        ("airport_code", T.StringType()),
        ("lat", T.DoubleType()),
        ("lon", T.DoubleType()),
        # JSON array of [lon, lat] points (outer ring) for polygon maps
        ("boundary", T.StringType()),
    )
)

GOLD_DIM_DATE_SCHEMA = T.StructType(
    _fields(
        ("date", T.DateType()),
        ("year", T.IntegerType()),
        ("quarter", T.IntegerType()),
        ("month", T.IntegerType()),
        ("month_name", T.StringType()),
        ("week_of_year", T.IntegerType()),
        ("day_of_month", T.IntegerType()),
        ("day_of_week", T.IntegerType()),
        ("day_name", T.StringType()),
        ("is_weekend", T.BooleanType()),
        ("is_holiday", T.BooleanType()),
        ("holiday_name", T.StringType()),
    )
)

GOLD_KPI_DAILY_SCHEMA = T.StructType(
    _DAY
    + _longs("trip_count", "passenger_sum")
    + _doubles("distance_sum", "duration_min_sum")
    + _sums("fare_sum", "tip_sum", "total_amount_sum")
    + _longs(
        "card_trip_count",
        "cash_trip_count",
        "airport_trip_count",
        "active_pickup_zones",
        "quarantine_count",
        "refund_count",
    )
    # Refunds/voids (negative); money sums above are already net of them
    + _sums("refund_amount_sum")
    # Newest Silver change reflected in this day; max over all rows = Gold watermark
    + _fields(("_silver_processed_at", T.TimestampType()))
)

GOLD_DEMAND_ZONE_HOURLY_SCHEMA = T.StructType(
    _DAY
    + _HOUR
    + _fields(
        ("day_of_week", T.IntegerType()),
        ("is_weekend", T.BooleanType()),
        ("location_id", T.IntegerType()),
        ("borough", T.StringType()),
        ("zone", T.StringType()),
    )
    + _longs("pickups", "dropoffs", "net_flow")
    + _sums("pickup_fare_sum")
    + _doubles("pickup_distance_sum")
)

GOLD_OD_FLOWS_DAILY_SCHEMA = T.StructType(
    _DAY
    + _fields(
        ("pu_location_id", T.IntegerType()),
        ("pu_borough", T.StringType()),
        ("pu_zone", T.StringType()),
        ("do_location_id", T.IntegerType()),
        ("do_borough", T.StringType()),
        ("do_zone", T.StringType()),
    )
    + _longs("trip_count")
    + _sums("fare_sum", "total_amount_sum")
    + _doubles("distance_sum", "duration_min_sum")
)

GOLD_REVENUE_BREAKDOWN_DAILY_SCHEMA = T.StructType(
    _DAY
    + _fields(
        ("payment_type", T.IntegerType()),
        ("payment_type_desc", T.StringType()),
        ("ratecode_id", T.IntegerType()),
        ("ratecode_desc", T.StringType()),
    )
    + _longs("trip_count", "refund_count")
    + _sums(
        "fare_sum",
        "extra_sum",
        "tip_sum",
        "tolls_sum",
        "mta_tax_sum",
        "improvement_surcharge_sum",
        "congestion_surcharge_sum",
        "airport_fee_sum",
        "total_amount_sum",
        "retained_revenue_sum",
        "pass_through_sum",
    )
)

GOLD_TRIP_EFFICIENCY_HOURLY_SCHEMA = T.StructType(
    _DAY
    + _HOUR
    + _fields(("pu_borough", T.StringType()))
    + _longs("trip_count")
    + _doubles("distance_sum", "duration_min_sum")
    + _sums("fare_sum", "total_amount_sum")
    + _longs(
        "dist_lt_1mi",
        "dist_1_3mi",
        "dist_3_10mi",
        "dist_gt_10mi",
        "dur_lt_10min",
        "dur_10_30min",
        "dur_30_60min",
        "dur_gt_60min",
    )
    # Percentiles are NOT additive: valid only at this grain
    + _doubles("duration_p50_min", "duration_p90_min")
)

GOLD_AIRPORT_HOURLY_SCHEMA = T.StructType(
    _DAY
    + _HOUR
    + _fields(("airport_code", T.StringType()), ("direction", T.StringType()))
    + _longs("trip_count", "flat_rate_trip_count")
    + _sums("fare_sum", "total_amount_sum", "airport_fee_sum")
    + _doubles("distance_sum", "duration_min_sum")
)

GOLD_TIPS_PAYMENT_DAILY_SCHEMA = T.StructType(
    _DAY
    + _HOUR
    + _fields(("pu_borough", T.StringType()), ("payment_type_desc", T.StringType()))
    + _longs("trip_count", "tipped_trip_count")
    + _sums("fare_sum", "tip_sum")
)

GOLD_VENDOR_DAILY_SCHEMA = T.StructType(
    _DAY
    + _fields(("vendor_id", T.IntegerType()), ("vendor_name", T.StringType()))
    + _longs("trip_count", "store_and_fwd_count")
    + _sums("total_amount_sum")
    + _doubles("distance_sum", "duration_min_sum")
)

GOLD_DATA_QUALITY_DAILY_SCHEMA = T.StructType(
    _DAY + _fields(("reject_reason", T.StringType())) + _longs("rejected_count")
)

GOLD_DIMS = {
    GOLD_DIM_ZONE: GOLD_DIM_ZONE_SCHEMA,
    GOLD_DIM_DATE: GOLD_DIM_DATE_SCHEMA,
}
GOLD_MARTS = {
    GOLD_KPI_DAILY: GOLD_KPI_DAILY_SCHEMA,
    GOLD_DEMAND_ZONE_HOURLY: GOLD_DEMAND_ZONE_HOURLY_SCHEMA,
    GOLD_OD_FLOWS_DAILY: GOLD_OD_FLOWS_DAILY_SCHEMA,
    GOLD_REVENUE_BREAKDOWN_DAILY: GOLD_REVENUE_BREAKDOWN_DAILY_SCHEMA,
    GOLD_TRIP_EFFICIENCY_HOURLY: GOLD_TRIP_EFFICIENCY_HOURLY_SCHEMA,
    GOLD_AIRPORT_HOURLY: GOLD_AIRPORT_HOURLY_SCHEMA,
    GOLD_TIPS_PAYMENT_DAILY: GOLD_TIPS_PAYMENT_DAILY_SCHEMA,
    GOLD_VENDOR_DAILY: GOLD_VENDOR_DAILY_SCHEMA,
    GOLD_DATA_QUALITY_DAILY: GOLD_DATA_QUALITY_DAILY_SCHEMA,
}


def _create_table(
    spark: SparkSession, name: str, schema: T.StructType, partitioned_by: Sequence[Column] = ()
) -> None:
    if spark.catalog.tableExists(f"{CATALOG}.{name}"):
        return
    writer = spark.createDataFrame([], schema).writeTo(name).using("iceberg")
    for key, value in _TABLE_PROPERTIES.items():
        writer = writer.tableProperty(key, value)
    if partitioned_by:
        writer = writer.partitionedBy(*partitioned_by)
    writer.create()


def ensure_tables(spark: SparkSession) -> None:
    for namespace in ("silver", "gold"):
        # The only SQL statement: PySpark has no DataFrame/Catalog API to create a namespace
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    _create_table(spark, SILVER_TAXI_ZONES, SILVER_TAXI_ZONES_SCHEMA)
    _create_table(spark, SILVER_TRIPS, SILVER_TRIPS_SCHEMA, [F.days("pickup_datetime")])
    _create_table(spark, SILVER_TRIPS_QUARANTINE, SILVER_TRIPS_QUARANTINE_SCHEMA)
    _create_table(spark, PIPELINE_WATERMARKS, PIPELINE_WATERMARKS_SCHEMA, [F.col("job")])
    for name, schema in GOLD_DIMS.items():
        _create_table(spark, name, schema)
    for name, schema in GOLD_MARTS.items():
        _create_table(spark, name, schema, [F.col("trip_date")])
