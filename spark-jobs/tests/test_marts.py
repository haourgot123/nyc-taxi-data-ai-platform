from datetime import date, datetime, timedelta
from decimal import Decimal

from lakehouse_jobs.silver_to_gold import marts

SILVER_SCHEMA = (
    "trip_id BIGINT, vendor_id INT, pickup_datetime TIMESTAMP_NTZ, "
    "dropoff_datetime TIMESTAMP_NTZ, trip_duration_min DOUBLE, passenger_count INT, "
    "trip_distance DOUBLE, ratecode_id INT, store_and_fwd BOOLEAN, "
    "pu_location_id INT, pu_borough STRING, pu_zone STRING, "
    "do_location_id INT, do_borough STRING, do_zone STRING, "
    "payment_type INT, payment_type_desc STRING, "
    "fare_amount DECIMAL(10,2), extra DECIMAL(10,2), mta_tax DECIMAL(10,2), "
    "tip_amount DECIMAL(10,2), tolls_amount DECIMAL(10,2), "
    "improvement_surcharge DECIMAL(10,2), total_amount DECIMAL(10,2), "
    "congestion_surcharge DECIMAL(10,2), airport_fee DECIMAL(10,2), is_adjustment BOOLEAN"
)
QUARANTINE_SCHEMA = "trip_id BIGINT, pickup_datetime TIMESTAMP_NTZ, reject_reasons ARRAY<STRING>"

JFK, MIDTOWN, SOHO = 132, 161, 211
ZONES = {
    JFK: ("Queens", "JFK Airport"),
    MIDTOWN: ("Manhattan", "Midtown Center"),
    SOHO: ("Manhattan", "SoHo"),
}
D1 = datetime(2024, 1, 1)


def trip(
    trip_id,
    pickup,
    minutes=20.0,
    pu=JFK,
    do=MIDTOWN,
    payment=1,
    ratecode=1,
    vendor=2,
    distance=5.0,
    fare="10.00",
    tip="2.00",
    total="15.00",
    airport_fee="0.00",
    store_and_fwd=False,
    adjustment=False,
):
    d = Decimal
    return (
        trip_id,
        vendor,
        pickup,
        pickup + timedelta(minutes=minutes),
        float(minutes),
        1,
        float(distance),
        ratecode,
        store_and_fwd,
        pu,
        *ZONES[pu],
        do,
        *ZONES[do],
        payment,
        {1: "Credit card", 2: "Cash", 4: "Dispute"}[payment],
        d(fare),
        d("1.00"),
        d("0.50"),
        d(tip),
        d("0.00"),
        d("1.00"),
        d(total),
        d("2.50"),
        d(airport_fee),
        adjustment,
    )


def silver(spark, rows):
    return spark.createDataFrame(rows, SILVER_SCHEMA)


def zones_df(spark):
    return spark.createDataFrame(
        [(k, *v) for k, v in ZONES.items()], "location_id INT, borough STRING, zone STRING"
    )


def at(hour, minute=0, day=0):
    return D1 + timedelta(days=day, hours=hour, minutes=minute)


def test_kpi_daily_counts_and_sums(spark):
    trips = silver(
        spark,
        [
            trip(1, at(8)),
            trip(2, at(9), pu=MIDTOWN, do=SOHO, payment=2, total="20.00"),
            trip(3, at(8, day=1)),
        ],
    )
    quarantine = spark.createDataFrame([(9, at(10), ["speed_over_80mph"])], QUARANTINE_SCHEMA)
    out = {r["trip_date"]: r for r in marts.kpi_daily(trips, quarantine).collect()}
    day1 = out[date(2024, 1, 1)]
    assert day1["trip_count"] == 2
    assert day1["total_amount_sum"] == Decimal("35.00")
    assert (day1["card_trip_count"], day1["cash_trip_count"]) == (1, 1)
    assert day1["airport_trip_count"] == 1
    assert day1["active_pickup_zones"] == 2
    assert day1["quarantine_count"] == 1
    assert out[date(2024, 1, 2)]["quarantine_count"] == 0


def test_refunds_net_revenue_but_do_not_count_as_trips(spark):
    trips = silver(
        spark,
        [
            trip(1, at(8), total="20.00"),
            # Refund of trip 1: same trip details, negative amounts
            trip(2, at(8), payment=4, fare="-10.00", tip="0.00", total="-20.00", adjustment=True),
            trip(3, at(9), pu=MIDTOWN, do=SOHO, total="15.00"),
        ],
    )
    quarantine = spark.createDataFrame([], QUARANTINE_SCHEMA)
    day = marts.kpi_daily(trips, quarantine).first()
    assert day["trip_count"] == 2
    assert day["refund_count"] == 1
    assert day["total_amount_sum"] == Decimal("15.00")  # 20 - 20 + 15 (net)
    assert day["refund_amount_sum"] == Decimal("-20.00")
    assert day["distance_sum"] == 10.0  # refund row's distance is not counted twice

    demand = {
        (r["trip_hour"], r["location_id"]): r["pickups"]
        for r in marts.demand_zone_hourly(trips, zones_df(spark)).collect()
    }
    assert demand[(8, JFK)] == 1

    revenue = {r["payment_type"]: r for r in marts.revenue_breakdown_daily(trips).collect()}
    assert (revenue[4]["trip_count"], revenue[4]["refund_count"]) == (0, 1)


def test_demand_counts_dropoffs_by_dropoff_hour_and_net_flow(spark):
    trips = silver(
        spark,
        [
            trip(1, at(8), pu=JFK, do=MIDTOWN),
            trip(2, at(8, 30), pu=JFK, do=MIDTOWN),
            # Picked up before midnight, dropped off on the next day
            trip(3, at(23, 50), minutes=30, pu=MIDTOWN, do=SOHO),
        ],
    )
    rows = marts.demand_zone_hourly(trips, zones_df(spark)).collect()
    out = {(r["trip_date"], r["trip_hour"], r["location_id"]): r for r in rows}

    jfk = out[(date(2024, 1, 1), 8, JFK)]
    assert (jfk["pickups"], jfk["dropoffs"], jfk["net_flow"]) == (2, 0, -2)
    assert jfk["zone"] == "JFK Airport"
    # Trips 1 (20 min) and 2 (dropoff 08:50) both end in Midtown within hour 8
    midtown = out[(date(2024, 1, 1), 8, MIDTOWN)]
    assert (midtown["dropoffs"], midtown["net_flow"]) == (2, 2)
    soho = out[(date(2024, 1, 2), 0, SOHO)]
    assert soho["dropoffs"] == 1
    assert (soho["day_of_week"], soho["is_weekend"]) == (2, False)  # Tuesday


def test_od_flows_groups_zone_pairs(spark):
    trips = silver(spark, [trip(1, at(8)), trip(2, at(9)), trip(3, at(9), do=SOHO)])
    out = {
        (r["pu_zone"], r["do_zone"]): r["trip_count"] for r in marts.od_flows_daily(trips).collect()
    }
    assert out == {("JFK Airport", "Midtown Center"): 2, ("JFK Airport", "SoHo"): 1}


def test_revenue_breakdown_splits_retained_and_pass_through(spark):
    trips = silver(spark, [trip(1, at(8), ratecode=2, airport_fee="1.75")])
    row = marts.revenue_breakdown_daily(trips).first()
    assert row["ratecode_desc"] == "JFK"
    # retained = fare 10 + extra 1 + tip 2
    assert row["retained_revenue_sum"] == Decimal("13.00")
    # pass-through = mta 0.5 + improvement 1 + congestion 2.5 + airport 1.75 + tolls 0
    assert row["pass_through_sum"] == Decimal("5.75")


def test_trip_efficiency_buckets(spark):
    trips = silver(
        spark,
        [
            trip(1, at(8), distance=0.5, minutes=5),
            trip(2, at(8), distance=2.0, minutes=15),
            trip(3, at(8), distance=12.0, minutes=70),
        ],
    )
    row = marts.trip_efficiency_hourly(trips).first()
    assert row["trip_count"] == 3
    assert (row["dist_lt_1mi"], row["dist_1_3mi"], row["dist_gt_10mi"]) == (1, 1, 1)
    assert (row["dur_lt_10min"], row["dur_10_30min"], row["dur_gt_60min"]) == (1, 1, 1)
    assert row["distance_sum"] == 14.5
    assert row["duration_p50_min"] == 15.0


def test_airport_hourly_counts_from_and_to(spark):
    trips = silver(
        spark,
        [
            trip(1, at(8), pu=JFK, do=MIDTOWN, ratecode=2),
            trip(2, at(8), pu=MIDTOWN, do=JFK),
            trip(3, at(8), pu=MIDTOWN, do=SOHO),  # not an airport trip
        ],
    )
    out = {(r["airport_code"], r["direction"]): r for r in marts.airport_hourly(trips).collect()}
    assert set(out) == {("JFK", "from"), ("JFK", "to")}
    assert out[("JFK", "from")]["flat_rate_trip_count"] == 1


def test_tips_and_vendor_marts(spark):
    trips = silver(
        spark,
        [
            trip(1, at(8), tip="3.00"),
            trip(2, at(8), tip="0.00", vendor=1, store_and_fwd=True),
        ],
    )
    tips = marts.tips_payment_daily(trips).first()
    assert (tips["trip_count"], tips["tipped_trip_count"]) == (2, 1)
    assert tips["tip_sum"] == Decimal("3.00")

    vendors = {r["vendor_id"]: r for r in marts.vendor_daily(trips).collect()}
    assert vendors[1]["vendor_name"] == "Creative Mobile Technologies"
    assert vendors[1]["store_and_fwd_count"] == 1
    assert vendors[2]["store_and_fwd_count"] == 0


def test_data_quality_explodes_reasons(spark):
    quarantine = spark.createDataFrame(
        [
            (1, at(8), ["speed_over_80mph", "negative_distance"]),
            (2, at(9), ["speed_over_80mph"]),
        ],
        QUARANTINE_SCHEMA,
    )
    out = {
        r["reject_reason"]: r["rejected_count"]
        for r in marts.data_quality_daily(quarantine).collect()
    }
    assert out == {"speed_over_80mph": 2, "negative_distance": 1}
