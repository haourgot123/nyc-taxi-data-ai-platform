"""Zone x hour grid, features, baselines and metrics for the demand model.

The single definition used by the notebook (training v0), the retrain job and the
scheduled forecasts: training and scoring must build features exactly the same way.

Clock: TLC timestamps are NYC wall-clock time without a time zone. Everything here
stays on that clock, the same convention as Silver/Gold.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import holidays
import numpy as np
import pandas as pd
import polars as pl

from demand_forecast.model import BOOLEAN, CATEGORICAL, FEATURES

NYC = ZoneInfo("America/New_York")

# Zones 264 ("Unknown") and 265 ("Outside of NYC") are not places a car can be sent to
FORECAST_ZONES = range(1, 264)
AIRPORT_ZONES = {1: "EWR", 132: "JFK", 138: "LGA"}

# The forecast is made at the start of hour T, knowing every complete hour before T.
# Horizon h = 1 is the hour starting at T, h = 6 the one starting at T + 5h
HORIZONS = range(1, 7)
WEEK = 168


# ---------- Dense zone x hour grid ----------


def _dst_irregular(hour: datetime) -> bool:
    """True for a wall-clock hour that does not exist (spring) or happens twice (autumn)."""
    first, second = hour.replace(tzinfo=NYC, fold=0), hour.replace(tzinfo=NYC, fold=1)
    return first.utcoffset() != second.utcoffset()


def build_grid(
    pickups: pl.DataFrame, zones: pl.DataFrame, start: datetime, end: datetime
) -> pl.DataFrame:
    """Every zone x every wall-clock hour in [start, end), with 0 where no trip happened.

    Without the zeros the model would only ever see busy hours. The grid is continuous
    (one row per wall-clock hour, the non-existent spring DST hour included), so a row
    shift is exactly an hour shift. The two DST hours are flagged: they are kept as
    inputs but never used as training targets or scored.
    """
    hours = pl.datetime_range(start, end, "1h", closed="left", eager=True).alias("hour")
    calendar = pl.DataFrame(hours).with_columns(
        pl.col("hour").map_elements(_dst_irregular, return_dtype=pl.Boolean).alias("dst_irregular")
    )
    return (
        zones.select("zone")
        .join(calendar, how="cross")
        .join(pickups, on=["zone", "hour"], how="left")
        .with_columns(pl.col("pickups").fill_null(0))
        .sort("zone", "hour")
    )


def mask_missing_hours(grid: pl.DataFrame) -> tuple[pl.DataFrame, list[datetime]]:
    """Turn hours with no pickup anywhere in the city into missing data (NULL counts).

    NYC never goes an hour without a single taxi trip, so such an hour is an ingestion
    gap, not a quiet hour. As NULL it is never a training target, and lags reading it
    are NULL, which LightGBM treats as missing instead of learning a fake drop to 0.
    The non-existent spring DST hour is left alone (it is flagged separately).
    """
    city = grid.group_by("hour").agg(
        pl.col("pickups").sum().alias("city"), pl.col("dst_irregular").first()
    )
    missing = city.filter((pl.col("city") == 0) & ~pl.col("dst_irregular"))["hour"].sort()
    masked = grid.with_columns(
        pl.when(pl.col("hour").is_in(missing.implode()))
        .then(None)
        .otherwise(pl.col("pickups"))
        .alias("pickups")
    )
    return masked, missing.to_list()


# ---------- Features ----------


def _holiday_dates(years: list[int]) -> set[date]:
    # Federal + New York State holidays
    return set(holidays.US(subdiv="NY", years=years).keys())


def build_features(grid: pl.DataFrame, zones: pl.DataFrame) -> pl.DataFrame:
    """One row per (zone, origin T, horizon h) with features known at T and the target.

    `last_hour` = T - 1h is the newest complete hour; `target_hour` = T + h - 1h.
    Every lag is taken relative to one of the two so nothing after last_hour leaks in:
    recent values relative to last_hour, seasonal values (same hour yesterday / last
    weeks) relative to target_hour, which is always at least 24h before it is known
    here because h <= 6.

    Missing hours (mask_missing_hours) stay missing as targets, but the features read
    them filled with the same hour of an earlier week: LightGBM turns a NULL it never
    saw in training into 0, and a model trained on gap-free data then forecasts almost
    nothing for a day after a gap. `last_hour_observed` says whether the newest hour is
    real data; origins without it are not trained on or scored.
    """
    by_zone = {"partition_by": "zone", "order_by": "hour"}
    borough = zones.select("zone", "borough")
    raw = pl.col("pickups")
    filled = pl.coalesce(raw, *[raw.shift(k * WEEK).over(**by_zone) for k in (1, 2, 3, 4)])
    y = pl.col("pickups_filled")

    # Recent state, indexed by last_hour (the row's own hour)
    base = (
        grid.join(borough, on="zone")
        .with_columns(filled.alias("pickups_filled"), raw.is_not_null().alias("last_hour_observed"))
        .with_columns(
            y.alias("lag_0"),
            y.shift(1).over(**by_zone).alias("lag_1"),
            y.shift(2).over(**by_zone).alias("lag_2"),
            y.rolling_mean(3).over(**by_zone).alias("mean_3h"),
            y.rolling_mean(24).over(**by_zone).alias("mean_24h"),
            # The same 3 hours one week earlier: is demand running above usual right now?
            y.shift(WEEK).rolling_mean(3).over(**by_zone).alias("mean_3h_last_week"),
            # Wider context: the zone's borough and the whole city in the last hour
            y.sum().over("borough", "hour").alias("borough_lag_0"),
            y.sum().over("hour").alias("city_lag_0"),
        )
        .with_columns(
            ((pl.col("mean_3h") + 1) / (pl.col("mean_3h_last_week") + 1)).alias(
                "trend_vs_last_week"
            ),
        )
        .rename({"hour": "last_hour"})
    )

    per_horizon = []
    for h in HORIZONS:
        # Shifting by -(h) reads the row h hours later; by (k - h) reads target_hour - k
        per_horizon.append(
            base.with_columns(
                pl.lit(h, dtype=pl.Int8).alias("horizon"),
                (pl.col("last_hour") + timedelta(hours=h)).alias("target_hour"),
                raw.shift(-h).over(partition_by="zone", order_by="last_hour").alias("target"),
                *[
                    y.shift(k - h)
                    .over(partition_by="zone", order_by="last_hour")
                    .alias(f"seasonal_{k}h")
                    for k in (24, WEEK, 2 * WEEK, 3 * WEEK, 4 * WEEK)
                ],
            )
        )
    df = pl.concat(per_horizon)
    # From the target hour itself, not shifted from the grid: when scoring, the target
    # hours lie after the data
    target_dst = df.select(pl.col("target_hour").unique()).with_columns(
        pl.col("target_hour")
        .map_elements(_dst_irregular, return_dtype=pl.Boolean)
        .alias("target_dst_irregular")
    )
    df = df.join(target_dst, on="target_hour")

    years = sorted({d.year for d in df.get_column("target_hour").dt.date().unique()})
    holiday_dates = list(_holiday_dates(years))
    th = pl.col("target_hour")
    return (
        df.with_columns(
            pl.mean_horizontal([f"seasonal_{k * WEEK}h" for k in (1, 2, 3, 4)]).alias(
                "seasonal_mean_4w"
            ),
            th.dt.hour().alias("hour"),
            th.dt.weekday().alias("day_of_week"),  # 1 = Monday
            (th.dt.weekday() >= 6).alias("is_weekend"),
            th.dt.date().is_in(holiday_dates).alias("is_holiday"),
        )
        .join(zones.select("zone", "service_zone", "is_airport"), on="zone")
        .drop("pickups", "pickups_filled", "dst_irregular", "mean_3h_last_week")
    )


# Simple forecasts the model has to beat, all computed from the feature columns
BASELINES = {
    "last_hour": "lag_0",  # demand stays as it was in the last hour
    "same_hour_last_week": "seasonal_168h",
    "mean_4_weeks": "seasonal_mean_4w",  # same hour and weekday, last 4 weeks
}


def to_model_input(df: pl.DataFrame) -> pd.DataFrame:
    """The model's input columns (model.FEATURES) with plain dtypes.

    Integers as int64, measures as float64 (lags are NULL near the start of the data),
    flags as bool, zone attributes as strings: the types a forecast job sends to the
    registered model. model.prepare turns them into what LightGBM needs.
    """
    integers = ["zone", "horizon", "hour", "day_of_week"]
    measures = [c for c in FEATURES if c not in integers + CATEGORICAL + BOOLEAN]
    return (
        df.select(
            *[pl.col(c).cast(pl.Int64) for c in integers],
            *[pl.col(c).cast(pl.Utf8) for c in CATEGORICAL if c not in integers],
            *[pl.col(c).cast(pl.Boolean) for c in BOOLEAN],
            *[pl.col(c).cast(pl.Float64) for c in measures],
        )
        .select(FEATURES)
        .to_pandas()
    )


# ---------- Metrics ----------


def wape(actual, forecast) -> float:
    """Weighted absolute percentage error: sum |error| / sum actual.

    Unlike MAPE it stays defined when many hours have 0 trips, and busy zones weigh
    more, which matches the cost of sending cars to the wrong place.
    """
    actual, forecast = np.asarray(actual, dtype=float), np.asarray(forecast, dtype=float)
    return float(np.abs(actual - forecast).sum() / actual.sum())
