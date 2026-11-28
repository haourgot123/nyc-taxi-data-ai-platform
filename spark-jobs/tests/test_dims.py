import json
from datetime import date

from lakehouse_jobs.silver_to_gold import dims


def test_date_rows_calendar_attributes_and_holidays():
    rows = {r[0]: r for r in dims.date_rows(date(2024, 1, 1), date(2024, 1, 15))}
    assert len(rows) == 15

    new_year = rows[date(2024, 1, 1)]
    # (date, year, quarter, month, month_name, week, day, dow, day_name, weekend, holiday, name)
    assert new_year[1:10] == (2024, 1, 1, "January", 1, 1, 1, "Monday", False)
    assert new_year[10] is True and "New Year" in new_year[11]

    assert rows[date(2024, 1, 6)][9] is True  # Saturday
    mlk = rows[date(2024, 1, 15)]
    assert mlk[10] is True and "Martin Luther King" in mlk[11]
    assert rows[date(2024, 1, 2)][10:] == (False, None)


def test_dim_zone_flags_airports_and_joins_centroids(spark):
    zones = spark.createDataFrame(
        [
            (132, "Queens", "JFK Airport", "Airports"),
            (161, "Manhattan", "Midtown Center", "Yellow Zone"),
            (264, "Unknown", "N/A", "N/A"),
        ],
        "location_id INT, borough STRING, zone STRING, service_zone STRING",
    )
    out = {
        r["location_id"]: r
        for r in dims.build_dim_zone(
            zones, dims.load_zone_centroids(spark), dims.load_zone_boundaries(spark)
        ).collect()
    }
    assert (out[132]["is_airport"], out[132]["airport_code"]) == (True, "JFK")
    assert out[161]["is_airport"] is False
    assert round(out[132]["lat"], 2) == 40.65
    # Zones without a shape (Unknown / Outside NYC) keep null coordinates
    assert out[264]["lat"] is None
    # Outline: closed ring of [lon, lat] points around JFK
    ring = json.loads(out[132]["boundary"])
    assert ring[0] == ring[-1] and len(ring) > 4
    assert all(-74.3 < lon < -73.6 and 40.4 < lat < 41.0 for lon, lat in ring)


def test_centroid_seed_covers_nyc_zones(spark):
    centroids = dims.load_zone_centroids(spark).collect()
    assert len(centroids) == 263
    assert all(40.4 < r["lat"] < 41.0 and -74.3 < r["lon"] < -73.6 for r in centroids)
