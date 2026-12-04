from datetime import datetime, timedelta

import polars as pl
import pytest

from demand_forecast import features as ft
from demand_forecast import model as dm

START = datetime(2026, 1, 1)
GRID_PICKUPS = {"zone": pl.Int64, "hour": pl.Datetime("us"), "pickups": pl.Int32}
END = START + timedelta(days=35)


@pytest.fixture(scope="module")
def zones() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "zone": [132, 161],
            "borough": ["Queens", "Manhattan"],
            "zone_name": ["JFK Airport", "Midtown Center"],
            "service_zone": ["Airports", "Yellow Zone"],
            "is_airport": [True, False],
        }
    )


@pytest.fixture(scope="module")
def grid(zones) -> pl.DataFrame:
    # Zone 161 has a unique count every hour (its hour index), so each lag can be
    # traced back to the exact hour it was read from. Zone 132 only has a few trips
    hours = pl.datetime_range(START, END, "1h", closed="left", eager=True)
    pickups = pl.DataFrame({"zone": 161, "hour": hours, "pickups": list(range(len(hours)))})
    pickups = pickups.with_columns(pl.col("pickups").cast(pl.Int32))
    sparse = pl.DataFrame(
        {"zone": [132], "hour": [START + timedelta(hours=5)], "pickups": [3]},
        schema=pickups.schema,
    )
    return ft.build_grid(pl.concat([pickups, sparse]), zones, START, END)


def _hour_index(t: datetime) -> int:
    return int((t - START).total_seconds() // 3600)


def test_grid_fills_missing_hours_with_zero(grid):
    jfk = grid.filter(pl.col("zone") == 132)
    assert jfk.height == 35 * 24
    assert jfk["pickups"].sum() == 3


@pytest.mark.parametrize("horizon", [1, 3, 6])
def test_lags_only_use_hours_before_the_origin(grid, zones, horizon):
    features = ft.build_features(grid, zones)
    target_hour = START + timedelta(days=30, hours=10)
    row = features.filter(
        (pl.col("zone") == 161)
        & (pl.col("target_hour") == target_hour)
        & (pl.col("horizon") == horizon)
    ).to_dicts()[0]
    t = _hour_index(target_hour)
    assert row["target"] == t
    # Newest known hour = origin - 1h = target - horizon
    assert row["last_hour"] == target_hour - timedelta(hours=horizon)
    assert row["lag_0"] == t - horizon
    assert row["lag_2"] == t - horizon - 2
    assert row["mean_3h"] == pytest.approx(t - horizon - 1)
    # Seasonal lags are relative to the target hour
    assert row["seasonal_24h"] == t - 24
    assert row["seasonal_168h"] == t - 168
    assert row["seasonal_mean_4w"] == pytest.approx(t - 168 * 2.5)


def test_model_input_round_trip(grid, zones):
    features = ft.build_features(grid, zones).drop_nulls("seasonal_672h").head(10)
    plain = ft.to_model_input(features)
    assert list(plain.columns) == dm.FEATURES
    assert plain["zone"].dtype == "int64"
    prepared = dm.prepare(plain)
    assert all(prepared[c].dtype == "category" for c in dm.CATEGORICAL)
    assert all(prepared[c].dtype == "int8" for c in dm.BOOLEAN)


def test_hours_without_any_pickup_become_missing(zones):
    hours = pl.datetime_range(START, START + timedelta(hours=6), "1h", closed="left", eager=True)
    pickups = (
        pl.DataFrame({"zone": 161, "hour": hours, "pickups": [5, 5, 0, 0, 5, 5]})
        .with_columns(pl.col("pickups").cast(pl.Int32))
        .filter(pl.col("pickups") > 0)
    )
    grid = ft.build_grid(pickups, zones, START, START + timedelta(hours=6))
    masked, missing = ft.mask_missing_hours(grid)
    assert missing == [START + timedelta(hours=2), START + timedelta(hours=3)]
    # A quiet zone in a normal hour stays 0; every zone in a gap hour becomes NULL
    assert masked.filter(pl.col("hour") == START)["pickups"].to_list() == [0, 5]
    assert masked.filter(pl.col("hour").is_in(missing))["pickups"].null_count() == 4


def test_dst_flag_comes_from_the_target_hour_even_after_the_data(zones):
    # Data ends just before the spring DST jump (2026-03-08 02:00 does not exist)
    start, end = datetime(2026, 3, 1), datetime(2026, 3, 8, 1)
    grid = ft.build_grid(pl.DataFrame(schema=GRID_PICKUPS), zones, start, end)
    newest = ft.build_features(grid, zones).filter(pl.col("last_hour") == end - timedelta(hours=1))
    flagged = newest.filter(pl.col("target_dst_irregular"))["target_hour"].unique().to_list()
    assert flagged == [datetime(2026, 3, 8, 2)]


def test_features_read_gaps_filled_from_last_week(zones):
    end = START + timedelta(days=21)
    hours = pl.datetime_range(START, end, "1h", closed="left", eager=True)
    gap = START + timedelta(days=14, hours=10)
    pickups = (
        pl.DataFrame({"zone": 161, "hour": hours, "pickups": [h.hour + 1 for h in hours]})
        .with_columns(pl.col("pickups").cast(pl.Int32))
        .filter(pl.col("hour") != gap)
    )
    grid, missing = ft.mask_missing_hours(ft.build_grid(pickups, zones, START, end))
    features = ft.build_features(grid, zones).filter(pl.col("zone") == 161)
    assert missing == [gap]
    # The gap hour is never a target...
    assert features.filter(pl.col("target_hour") == gap)["target"].null_count() == 6
    # ...an origin right after it is flagged, its lag reads last week's value (11)...
    after = features.filter((pl.col("last_hour") == gap) & (pl.col("horizon") == 1)).row(
        0, named=True
    )
    assert not after["last_hour_observed"]
    assert after["lag_0"] == 11
    # ...and the next origin has a complete recent state
    later = features.filter(pl.col("last_hour") == gap + timedelta(hours=1)).row(0, named=True)
    assert later["last_hour_observed"]
    assert later["lag_1"] == 11 and later["mean_3h"] is not None
