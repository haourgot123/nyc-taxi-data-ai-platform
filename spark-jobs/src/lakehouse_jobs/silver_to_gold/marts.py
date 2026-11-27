"""Gold marts as pure functions of Silver DataFrames (no I/O, unit-testable).

Conventions:
* `trip_date` / `trip_hour` come from the pickup time (NYC local time), except dropoff
  counts in the demand mart, which use the dropoff time.
* Measures are additive (sums and counts) so dashboards can roll them up correctly.
* Refund/void rows (`is_adjustment`) mirror an earlier trip with negative amounts:
  money sums include them (net revenue); counts, distance and duration skip them.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from lakehouse_jobs.silver_to_gold import reference as ref

MONEY_SUM = "decimal(16,2)"
AIRPORT_IDS = list(ref.AIRPORTS)


# ---------- helpers ----------


def with_time_attrs(df: DataFrame, ts_col: str = "pickup_datetime") -> DataFrame:
    """Add trip_date / trip_hour derived from a timestamp column."""
    return df.withColumn("trip_date", F.to_date(ts_col)).withColumn("trip_hour", F.hour(ts_col))


def with_day_attrs(df: DataFrame) -> DataFrame:
    """Add ISO day_of_week (1 = Monday) and is_weekend from trip_date."""
    # dayofweek(): 1 = Sunday ... 7 = Saturday -> ISO: 1 = Monday ... 7 = Sunday
    iso_dow = ((F.dayofweek("trip_date") + 5) % 7) + 1
    return df.withColumn("day_of_week", iso_dow).withColumn("is_weekend", iso_dow >= 6)


def _is_trip() -> Column:
    """True for real trips, false for refund/void adjustment rows."""
    return ~F.coalesce(F.col("is_adjustment"), F.lit(False))


def _money(col: str) -> Column:
    """Net money sum: adjustment rows (negative) are included on purpose."""
    return F.sum(F.coalesce(F.col(col), F.lit(0))).cast(MONEY_SUM)


def _dsum(col: str) -> Column:
    """Sum of an operational metric (distance, duration) over real trips only."""
    return F.round(F.sum(F.when(_is_trip(), F.col(col))), 2).cast("double")


def _count_if(cond: Column) -> Column:
    """Number of real trips matching `cond`."""
    return F.sum(F.when(cond & _is_trip(), 1).otherwise(0)).cast("long")


def _trip_count() -> Column:
    return _count_if(F.lit(True))


def _refund_count() -> Column:
    return F.sum(F.when(_is_trip(), 0).otherwise(1)).cast("long")


def _label(mapping: dict, col: str) -> Column:
    return F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])[F.col(col)]


def _is_airport_trip() -> Column:
    return F.col("pu_location_id").isin(AIRPORT_IDS) | F.col("do_location_id").isin(AIRPORT_IDS)


# ---------- marts ----------


def kpi_daily(trips: DataFrame, quarantine: DataFrame) -> DataFrame:
    """Executive overview: one row per day."""
    daily = (
        with_time_attrs(trips)
        .groupBy("trip_date")
        .agg(
            _trip_count().alias("trip_count"),
            F.sum(F.when(_is_trip(), F.col("passenger_count"))).cast("long").alias("passenger_sum"),
            _dsum("trip_distance").alias("distance_sum"),
            _dsum("trip_duration_min").alias("duration_min_sum"),
            _money("fare_amount").alias("fare_sum"),
            _money("tip_amount").alias("tip_sum"),
            _money("total_amount").alias("total_amount_sum"),
            _count_if(F.col("payment_type") == ref.CARD_PAYMENT).alias("card_trip_count"),
            _count_if(F.col("payment_type") == ref.CASH_PAYMENT).alias("cash_trip_count"),
            _count_if(_is_airport_trip()).alias("airport_trip_count"),
            F.countDistinct(F.when(_is_trip(), F.col("pu_location_id"))).alias(
                "active_pickup_zones"
            ),
            _refund_count().alias("refund_count"),
            # 0 (not null) on days without refunds
            F.coalesce(F.sum(F.when(~_is_trip(), F.col("total_amount"))), F.lit(0))
            .cast(MONEY_SUM)
            .alias("refund_amount_sum"),
        )
    )
    rejected = (
        with_time_attrs(quarantine).groupBy("trip_date").agg(F.count("*").alias("quarantine_count"))
    )
    return daily.join(rejected, "trip_date", "left").fillna(0, subset=["quarantine_count"])


def demand_zone_hourly(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Dispatch view: pickups vs dropoffs per zone and hour.

    net_flow > 0 means more cabs arrive than leave: vehicles pile up there and can be
    repositioned. `trips` must include trips picked up the previous day so that dropoffs
    after midnight are counted; the caller filters the output to the target days.
    """
    pickups = (
        with_time_attrs(trips, "pickup_datetime")
        .groupBy("trip_date", "trip_hour", F.col("pu_location_id").alias("location_id"))
        .agg(
            _trip_count().alias("pickups"),
            _money("fare_amount").alias("pickup_fare_sum"),
            _dsum("trip_distance").alias("pickup_distance_sum"),
        )
    )
    dropoffs = (
        with_time_attrs(trips, "dropoff_datetime")
        .groupBy("trip_date", "trip_hour", F.col("do_location_id").alias("location_id"))
        .agg(_trip_count().alias("dropoffs"))
    )
    names = zones.select("location_id", "borough", "zone")
    return with_day_attrs(
        pickups.join(dropoffs, ["trip_date", "trip_hour", "location_id"], "full")
        .fillna(0, subset=["pickups", "dropoffs", "pickup_distance_sum"])
        .withColumn("pickup_fare_sum", F.coalesce("pickup_fare_sum", F.lit(0).cast(MONEY_SUM)))
        .withColumn("net_flow", F.col("dropoffs") - F.col("pickups"))
        .join(F.broadcast(names), "location_id", "left")
    )


def od_flows_daily(trips: DataFrame) -> DataFrame:
    """Origin -> destination flows per zone pair (borough level = group by in BI)."""
    return (
        with_time_attrs(trips)
        .groupBy(
            "trip_date",
            "pu_location_id",
            "pu_borough",
            "pu_zone",
            "do_location_id",
            "do_borough",
            "do_zone",
        )
        .agg(
            _trip_count().alias("trip_count"),
            _money("fare_amount").alias("fare_sum"),
            _money("total_amount").alias("total_amount_sum"),
            _dsum("trip_distance").alias("distance_sum"),
            _dsum("trip_duration_min").alias("duration_min_sum"),
        )
    )


def revenue_breakdown_daily(trips: DataFrame) -> DataFrame:
    """Finance view: every money component, split into retained vs pass-through amounts."""
    components = {
        "fare_sum": "fare_amount",
        "extra_sum": "extra",
        "tip_sum": "tip_amount",
        "tolls_sum": "tolls_amount",
        "mta_tax_sum": "mta_tax",
        "improvement_surcharge_sum": "improvement_surcharge",
        "congestion_surcharge_sum": "congestion_surcharge",
        "airport_fee_sum": "airport_fee",
        "total_amount_sum": "total_amount",
    }
    retained = ["fare_sum", "extra_sum", "tip_sum"]
    # Taxes, surcharges and tolls are collected for third parties (MTA, city, bridges)
    pass_through = [
        "mta_tax_sum",
        "improvement_surcharge_sum",
        "congestion_surcharge_sum",
        "airport_fee_sum",
        "tolls_sum",
    ]
    agg = (
        with_time_attrs(trips)
        .withColumn("ratecode_desc", _label(ref.RATECODES, "ratecode_id"))
        .groupBy("trip_date", "payment_type", "payment_type_desc", "ratecode_id", "ratecode_desc")
        .agg(
            _trip_count().alias("trip_count"),
            _refund_count().alias("refund_count"),
            *[_money(src).alias(name) for name, src in components.items()],
        )
    )
    return agg.withColumn(
        "retained_revenue_sum", sum(F.col(c) for c in retained).cast(MONEY_SUM)
    ).withColumn("pass_through_sum", sum(F.col(c) for c in pass_through).cast(MONEY_SUM))


def trip_efficiency_hourly(trips: DataFrame) -> DataFrame:
    """Pricing / congestion view: speed, revenue per minute and trip length mix."""
    dist = F.col("trip_distance")
    dur = F.col("trip_duration_min")
    agg = (
        with_time_attrs(trips)
        .groupBy("trip_date", "trip_hour", "pu_borough")
        .agg(
            _trip_count().alias("trip_count"),
            _dsum("trip_distance").alias("distance_sum"),
            _dsum("trip_duration_min").alias("duration_min_sum"),
            _money("fare_amount").alias("fare_sum"),
            _money("total_amount").alias("total_amount_sum"),
            _count_if(dist < 1).alias("dist_lt_1mi"),
            _count_if((dist >= 1) & (dist < 3)).alias("dist_1_3mi"),
            _count_if((dist >= 3) & (dist < 10)).alias("dist_3_10mi"),
            _count_if(dist >= 10).alias("dist_gt_10mi"),
            _count_if(dur < 10).alias("dur_lt_10min"),
            _count_if((dur >= 10) & (dur < 30)).alias("dur_10_30min"),
            _count_if((dur >= 30) & (dur < 60)).alias("dur_30_60min"),
            _count_if(dur >= 60).alias("dur_gt_60min"),
            F.percentile_approx(F.when(_is_trip(), dur), [0.5, 0.9]).alias("_pct"),
        )
    )
    return (
        agg.withColumn("duration_p50_min", F.col("_pct")[0].cast("double"))
        .withColumn("duration_p90_min", F.col("_pct")[1].cast("double"))
        .drop("_pct")
    )


def airport_hourly(trips: DataFrame) -> DataFrame:
    """Airport business: trips from / to JFK, LGA and EWR per hour.

    A trip between two airports counts once as `from` the origin and once as `to` the
    destination.
    """
    base = with_time_attrs(trips)
    legs = (
        base.filter(F.col("pu_location_id").isin(AIRPORT_IDS))
        .withColumns(
            {"airport_code": _label(ref.AIRPORTS, "pu_location_id"), "direction": F.lit("from")}
        )
        .unionByName(
            base.filter(F.col("do_location_id").isin(AIRPORT_IDS)).withColumns(
                {"airport_code": _label(ref.AIRPORTS, "do_location_id"), "direction": F.lit("to")}
            )
        )
    )
    return legs.groupBy("trip_date", "trip_hour", "airport_code", "direction").agg(
        _trip_count().alias("trip_count"),
        _count_if(F.col("ratecode_id") == ref.JFK_FLAT_RATECODE).alias("flat_rate_trip_count"),
        _money("fare_amount").alias("fare_sum"),
        _money("total_amount").alias("total_amount_sum"),
        _money("airport_fee").alias("airport_fee_sum"),
        _dsum("trip_distance").alias("distance_sum"),
        _dsum("trip_duration_min").alias("duration_min_sum"),
    )


def tips_payment_daily(trips: DataFrame) -> DataFrame:
    """Tipping behaviour per hour, borough and payment type.

    Only card tips are recorded by the meter; cash tips are missing from the source data.
    """
    return (
        with_time_attrs(trips)
        .groupBy("trip_date", "trip_hour", "pu_borough", "payment_type_desc")
        .agg(
            _trip_count().alias("trip_count"),
            _count_if(F.col("tip_amount") > 0).alias("tipped_trip_count"),
            _money("fare_amount").alias("fare_sum"),
            _money("tip_amount").alias("tip_sum"),
        )
    )


def vendor_daily(trips: DataFrame) -> DataFrame:
    """Per technology vendor: market share and store-and-forward (connectivity) rate."""
    return (
        with_time_attrs(trips)
        .withColumn("vendor_name", _label(ref.VENDORS, "vendor_id"))
        .groupBy("trip_date", "vendor_id", "vendor_name")
        .agg(
            _trip_count().alias("trip_count"),
            _count_if(F.col("store_and_fwd")).alias("store_and_fwd_count"),
            _money("total_amount").alias("total_amount_sum"),
            _dsum("trip_distance").alias("distance_sum"),
            _dsum("trip_duration_min").alias("duration_min_sum"),
        )
    )


def data_quality_daily(quarantine: DataFrame) -> DataFrame:
    """Rejected rows per day and reason (a row can fail several rules)."""
    return (
        with_time_attrs(quarantine)
        .select("trip_date", F.explode("reject_reasons").alias("reject_reason"))
        .groupBy("trip_date", "reject_reason")
        .agg(F.count("*").alias("rejected_count"))
    )
