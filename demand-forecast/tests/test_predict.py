from datetime import UTC, datetime, timedelta

import polars as pl
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from demand_forecast import features as ft
from demand_forecast import store
from demand_forecast.predict import origins_to_score, select_origins
from demand_forecast.retrain import LAG_WARMUP, NotDue

H = timedelta(hours=1)
START = datetime(2026, 1, 1)
DATA_END = START + timedelta(days=40)
WEEK = timedelta(days=7)


def test_first_run_scores_the_backfill_window():
    first, last = origins_to_score(DATA_END, None, START, WEEK)
    assert last == DATA_END
    assert first == DATA_END - WEEK + H
    assert int((last - first) / H) + 1 == 168


def test_next_run_continues_after_the_last_scored_origin():
    first, last = origins_to_score(DATA_END + 30 * H, DATA_END, START, WEEK)
    assert (first, last) == (DATA_END + H, DATA_END + 30 * H)


def test_nothing_new_is_not_due():
    with pytest.raises(NotDue, match="already scored"):
        origins_to_score(DATA_END, DATA_END, START, WEEK)


def test_short_history_waits_for_the_lag_warmup():
    with pytest.raises(NotDue, match="days of history"):
        origins_to_score(START + timedelta(days=10), None, START, WEEK)
    first, _ = origins_to_score(START + timedelta(days=30), None, START, WEEK)
    assert first == START + LAG_WARMUP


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


def test_select_origins_uses_only_hours_before_the_origin(zones):
    end = START + timedelta(days=35)
    hours = pl.datetime_range(START, end, "1h", closed="left", eager=True)
    pickups = pl.DataFrame(
        {"zone": 161, "hour": hours, "pickups": list(range(1, len(hours) + 1))}
    ).with_columns(pl.col("pickups").cast(pl.Int32))
    grid = ft.build_grid(pickups, zones, START, end)
    rows = select_origins(ft.build_features(grid, zones), end - 2 * H, end)
    # Every origin up to data_end, each with 2 zones x 6 horizons
    assert rows["origin"].unique().sort().to_list() == [end - 2 * H, end - H, end]
    assert rows.height == 3 * 2 * 6
    newest = rows.filter((pl.col("origin") == end) & (pl.col("zone") == 161))
    # The newest origin knows the last complete hour and forecasts the hours after it
    assert newest["lag_0"].unique().to_list() == [len(hours)]
    assert newest["target_hour"].to_list() == [end + (h - 1) * H for h in ft.HORIZONS]
    assert newest["target"].null_count() == 6


def test_select_origins_skips_origins_after_a_gap(zones):
    end = START + timedelta(days=35)
    hours = pl.datetime_range(START, end, "1h", closed="left", eager=True)
    pickups = (
        pl.DataFrame({"zone": 161, "hour": hours, "pickups": 5})
        .with_columns(pl.col("pickups").cast(pl.Int32))
        .filter(pl.col("hour") != end - 2 * H)
    )
    grid, missing = ft.mask_missing_hours(ft.build_grid(pickups, zones, START, end))
    rows = select_origins(ft.build_features(grid, zones), end - 2 * H, end)
    assert missing == [end - 2 * H]
    assert end - H not in rows["origin"].to_list()


def _forecasts(origins: list[datetime], value: float) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "zone": z,
                "origin": o,
                "horizon": h,
                "target_hour": o + (h - 1) * H,
                "forecast": value,
                "model_name": "m",
                "model_version": "1",
                "created_at": datetime.now(UTC),
            }
            for o in origins
            for z in (132, 161)
            for h in ft.HORIZONS
        ]
    )


def test_store_write_replaces_a_rescored_range(tmp_path):
    catalog = SqlCatalog(
        "test", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}"
    )
    table = store.ensure_table(catalog)
    assert store.last_origin(table, since=START) is None

    origins = [START + i * H for i in range(3)]
    store.write(table, _forecasts(origins, 1.0).to_arrow(), origins[0], origins[-1])
    # A retry of the last two origins must replace them, not add duplicates
    store.write(table, _forecasts(origins[1:], 2.0).to_arrow(), origins[1], origins[-1])

    data = pl.from_arrow(table.refresh().scan().to_arrow())
    assert data.height == 3 * 2 * 6
    by_origin = data.group_by("origin").agg(pl.col("forecast").max()).sort("origin")
    assert by_origin["forecast"].to_list() == [1.0, 2.0, 2.0]
    assert store.last_origin(table, since=START) == origins[-1]
    # Opening again finds the existing table
    assert store.ensure_table(catalog).schema() == table.schema()
