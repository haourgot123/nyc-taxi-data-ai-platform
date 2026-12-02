from datetime import datetime
from decimal import Decimal

from pyspark.sql import types as T

from lakehouse_jobs.bronze_to_silver import transforms as tf

CDC = T.StructType(
    [
        T.StructField("op", T.StringType()),
        T.StructField("ts", T.TimestampType()),
        T.StructField("offset", T.LongType()),
    ]
)
BRONZE = T.StructType(
    [
        T.StructField("trip_id", T.LongType()),
        T.StructField("vendor_id", T.IntegerType()),
        T.StructField("pickup_datetime", T.TimestampType()),
        T.StructField("dropoff_datetime", T.TimestampType()),
        T.StructField("passenger_count", T.IntegerType()),
        T.StructField("trip_distance", T.DoubleType()),
        T.StructField("ratecode_id", T.IntegerType()),
        T.StructField("store_and_fwd_flag", T.StringType()),
        T.StructField("pu_location_id", T.IntegerType()),
        T.StructField("do_location_id", T.IntegerType()),
        T.StructField("payment_type", T.IntegerType()),
        *[T.StructField(c, T.DoubleType()) for c in tf.MONEY_COLUMNS],
        T.StructField("_cdc", CDC),
    ]
)

PICKUP = datetime(2024, 1, 1, 8, 0, 0)
DROPOFF = datetime(2024, 1, 1, 8, 15, 30)
TS = datetime(2026, 11, 27, 12, 0, 0)
LATER = datetime(2026, 11, 27, 12, 5, 0)


def bronze_row(trip_id=1, offset=1, op="I", ts=TS, **overrides):
    row = {
        "trip_id": trip_id,
        "vendor_id": 2,
        "pickup_datetime": PICKUP,
        "dropoff_datetime": DROPOFF,
        "passenger_count": 1,
        "trip_distance": 2.5,
        "ratecode_id": 1,
        "store_and_fwd_flag": "N",
        "pu_location_id": 132,
        "do_location_id": 236,
        "payment_type": 1,
        **{c: 1.0 for c in tf.MONEY_COLUMNS},
        "_cdc": (op, ts, offset),
    }
    row.update(overrides)
    return tuple(row[f.name] for f in BRONZE.fields)


def bronze_df(spark, rows):
    return spark.createDataFrame(rows, BRONZE)


def test_latest_per_key_keeps_newest_event(spark):
    df = bronze_df(
        spark,
        [
            bronze_row(trip_id=1, offset=10, tip_amount=1.0),
            bronze_row(trip_id=1, offset=12, op="U", ts=LATER, tip_amount=3.0),
            bronze_row(trip_id=2, offset=11),
        ],
    )
    out = {r["trip_id"]: r for r in tf.latest_per_key(df, "trip_id").collect()}
    assert set(out) == {1, 2}
    assert out[1]["_cdc"]["offset"] == 12
    assert out[1]["tip_amount"] == 3.0


def test_latest_per_key_survives_kafka_offset_reset(spark):
    # Kafka cluster rebuilt between the two events: the newer one has a smaller offset
    df = bronze_df(
        spark,
        [
            bronze_row(trip_id=1, offset=5000, tip_amount=1.0),
            bronze_row(trip_id=1, offset=3, op="U", ts=LATER, tip_amount=3.0),
        ],
    )
    (row,) = tf.latest_per_key(df, "trip_id").collect()
    assert row["tip_amount"] == 3.0


def test_latest_per_key_breaks_same_millisecond_ties_by_offset(spark):
    df = bronze_df(
        spark,
        [
            bronze_row(trip_id=1, offset=10, tip_amount=1.0),
            bronze_row(trip_id=1, offset=11, op="U", tip_amount=3.0),
        ],
    )
    (row,) = tf.latest_per_key(df, "trip_id").collect()
    assert row["tip_amount"] == 3.0


def test_standardize_preserves_wall_clock_and_casts(spark):
    row = tf.standardize_trips(bronze_df(spark, [bronze_row(fare_amount=12.345)])).first()
    # timestamp_ntz keeps the original NYC wall-clock time
    assert row["pickup_datetime"] == PICKUP
    assert row["trip_duration_min"] == 15.5
    assert row["fare_amount"] == Decimal("12.35")
    assert row["store_and_fwd"] is False
    assert (row["_cdc_op"], row["_bronze_offset"]) == ("I", 1)


def _reasons(spark, **overrides):
    df = tf.standardize_trips(bronze_df(spark, [bronze_row(**overrides)]))
    return tf.add_reject_reasons(df).first()["reject_reasons"]


def test_valid_trip_has_no_reject_reasons(spark):
    assert _reasons(spark) == []


def test_each_rule_is_reported(spark):
    assert _reasons(spark, dropoff_datetime=PICKUP) == ["dropoff_not_after_pickup"]
    assert _reasons(spark, dropoff_datetime=datetime(2024, 1, 2, 9, 0)) == ["duration_over_24h"]
    assert _reasons(spark, trip_distance=-1.0) == ["negative_distance"]
    # 28,339 miles in 15.5 minutes: broken odometer
    assert _reasons(spark, trip_distance=28339.6) == ["speed_over_80mph"]
    assert _reasons(spark, passenger_count=12) == ["invalid_passenger_count"]
    assert _reasons(spark, pu_location_id=999) == ["unknown_pickup_location"]
    assert _reasons(spark, do_location_id=0) == ["unknown_dropoff_location"]


def test_long_genuine_trip_is_kept(spark):
    # 233 miles in ~3h39m (~64 mph): a real out-of-town ride, not an error
    assert (
        _reasons(spark, trip_distance=233.25, dropoff_datetime=datetime(2024, 1, 1, 11, 39)) == []
    )


def test_multiple_failures_are_all_listed(spark):
    assert _reasons(spark, passenger_count=12, pu_location_id=999) == [
        "invalid_passenger_count",
        "unknown_pickup_location",
    ]


def test_negative_amounts_are_kept_as_adjustments(spark):
    df = tf.standardize_trips(
        bronze_df(
            spark,
            [bronze_row(trip_id=1, fare_amount=-21.25, total_amount=-25.0), bronze_row(trip_id=2)],
        )
    )
    out = {r["trip_id"]: r for r in tf.add_reject_reasons(df).collect()}
    # Refunds are not data errors: no reject reason, just flagged
    assert out[1]["reject_reasons"] == []
    assert out[1]["is_adjustment"] is True
    assert out[2]["is_adjustment"] is False


def test_nulls_do_not_fail_rules(spark):
    assert _reasons(spark, passenger_count=None, trip_distance=None) == []


def test_split_routes_deletes_valid_and_rejected(spark):
    df = tf.standardize_trips(
        bronze_df(
            spark,
            [
                bronze_row(trip_id=1),
                bronze_row(trip_id=2, trip_distance=-3.0),
                bronze_row(trip_id=3, op="D", trip_distance=-3.0),
            ],
        )
    )
    valid, rejected, deletes = tf.split_valid_rejected(df)
    assert [r["trip_id"] for r in valid.collect()] == [1]
    assert [r["trip_id"] for r in rejected.collect()] == [2]
    # Deletes bypass validation even if their (stale) values look invalid
    assert [r["trip_id"] for r in deletes.collect()] == [3]


def test_enrich_adds_zone_names_and_payment_label(spark):
    zones = spark.createDataFrame(
        [
            (132, "Queens", "JFK Airport", "Airports"),
            (236, "Manhattan", "UES North", "Yellow Zone"),
        ],
        "location_id INT, borough STRING, zone STRING, service_zone STRING",
    )
    trips = tf.standardize_trips(
        bronze_df(spark, [bronze_row(), bronze_row(trip_id=2, pu_location_id=7)])
    )
    out = {r["trip_id"]: r for r in tf.enrich_trips(trips, zones).collect()}
    assert (out[1]["pu_zone"], out[1]["do_borough"]) == ("JFK Airport", "Manhattan")
    assert out[1]["payment_type_desc"] == "Credit card"
    # Unknown zone keeps the trip (left join) with null names
    assert out[2]["pu_zone"] is None


# ---------- upsert without MERGE ----------

UPSERT_COLUMNS = ["trip_id", "tip_amount", "_bronze_offset", "_bronze_ts"]
CURRENT_SCHEMA = "trip_id BIGINT, tip_amount DOUBLE, _bronze_offset BIGINT, _bronze_ts TIMESTAMP"
UPSERT_SCHEMA = CURRENT_SCHEMA + ", _cdc_op STRING"
DELETE_SCHEMA = "trip_id BIGINT, _cdc_op STRING, _bronze_offset BIGINT, _bronze_ts TIMESTAMP"


def _at(minute):
    return datetime(2026, 11, 27, 12, minute, 0)


def _rows(df):
    return sorted((r["trip_id"], r["tip_amount"], r["_bronze_offset"]) for r in df.collect())


def test_apply_changes_upserts_deletes_and_ignores_stale_events(spark):
    current = spark.createDataFrame(
        [(1, 1.0, 10, _at(1)), (2, 2.0, 20, _at(2)), (3, 3.0, 30, _at(3))], CURRENT_SCHEMA
    )
    upserts = spark.createDataFrame(
        [
            (1, 9.0, 40, _at(4), "U"),  # newer -> replaces
            (3, 0.0, 25, _at(2), "U"),  # older than stored -> ignored
            (4, 4.0, 41, _at(4), "I"),  # new trip -> inserted
        ],
        UPSERT_SCHEMA,
    )
    deletes = spark.createDataFrame([(2, "D", 42, _at(5))], DELETE_SCHEMA)
    out = tf.apply_changes(current, upserts, deletes, UPSERT_COLUMNS)
    assert _rows(out) == [(1, 9.0, 40), (3, 3.0, 30), (4, 4.0, 41)]


def test_apply_changes_survives_kafka_offset_reset(spark):
    # Stored rows came from the old Kafka cluster (large offsets); the new cluster
    # restarted at 0, so newer events carry smaller offsets but later capture times
    current = spark.createDataFrame(
        [(1, 1.0, 5000, _at(1)), (2, 2.0, 5001, _at(1))], CURRENT_SCHEMA
    )
    upserts = spark.createDataFrame([(1, 9.0, 3, _at(9), "U")], UPSERT_SCHEMA)
    deletes = spark.createDataFrame([(2, "D", 4, _at(9))], DELETE_SCHEMA)
    out = tf.apply_changes(current, upserts, deletes, UPSERT_COLUMNS)
    assert _rows(out) == [(1, 9.0, 3)]


def test_apply_changes_is_idempotent(spark):
    current = spark.createDataFrame([(1, 9.0, 40, _at(4))], CURRENT_SCHEMA)
    # Re-applying the event that produced the stored row changes nothing
    upserts = spark.createDataFrame([(1, 9.0, 40, _at(4), "U")], UPSERT_SCHEMA)
    deletes = spark.createDataFrame([], DELETE_SCHEMA)
    assert _rows(tf.apply_changes(current, upserts, deletes, UPSERT_COLUMNS)) == [(1, 9.0, 40)]


def test_day_ranges_merges_consecutive_days():
    from datetime import date

    days = [date(2024, 1, 3), date(2024, 1, 1), date(2024, 1, 2), date(2024, 1, 5)]
    assert tf.day_ranges(days) == [
        (date(2024, 1, 1), date(2024, 1, 4)),
        (date(2024, 1, 5), date(2024, 1, 6)),
    ]


def test_in_day_ranges_filters_half_open_ranges(spark):
    from datetime import date

    df = spark.createDataFrame(
        [
            (1, datetime(2024, 1, 1, 0, 0)),
            (2, datetime(2024, 1, 1, 23, 59)),
            (3, datetime(2024, 1, 2)),
        ],
        "trip_id BIGINT, ts TIMESTAMP_NTZ",
    )
    cond = tf.in_day_ranges("ts", [(date(2024, 1, 1), date(2024, 1, 2))])
    assert sorted(r["trip_id"] for r in df.filter(cond).collect()) == [1, 2]
