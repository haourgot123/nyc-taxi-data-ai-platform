"""Batch scoring: forecast every zone for the next 1-6 hours, into ml.demand_forecast.

Runs after each Gold refresh. Every origin T (start of an hour) whose previous hour is
now complete in Gold gets a forecast from the current @champion, built with the same
features as training and only from hours before T. A refresh can bring many new hours
at once (the simulator replays faster than real time), so each run scores every origin
since the last one written: a backfilled forecast is still the one the model would
have made at T, because nothing after T goes into it.
"""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime, timedelta

import mlflow
import polars as pl

from demand_forecast import features as ft
from demand_forecast import registry, sources, store
from demand_forecast.retrain import LAG_WARMUP, NotDue

log = logging.getLogger(__name__)

HOUR = timedelta(hours=1)


def origins_to_score(
    data_end: datetime,
    last_scored: datetime | None,
    history_start: datetime,
    max_backfill: timedelta,
) -> tuple[datetime, datetime]:
    """First and last origin (inclusive) to score; raises NotDue when there are none.

    The newest origin is data_end: the forecast made knowing every hour before it.
    Origins need LAG_WARMUP of history before them (the 4-week seasonal lags), and a run
    goes back at most `max_backfill`, so a long outage does not turn into a huge job.
    """
    last = data_end
    first = max(data_end - max_backfill + HOUR, history_start + LAG_WARMUP)
    if last_scored is not None:
        first = max(first, last_scored + HOUR)
    if first > last:
        if last_scored is not None and last_scored >= last:
            raise NotDue(f"already scored up to origin {last_scored}")
        raise NotDue(
            f"Gold has data from {history_start} to {data_end}: forecasts need "
            f"{LAG_WARMUP.days} days of history"
        )
    return first, last


def select_origins(features: pl.DataFrame, first: datetime, last: datetime) -> pl.DataFrame:
    """Feature rows for origins in [first, last], with `origin` added.

    Skips origins whose last hour is an ingestion gap (their recent state would be made
    up) and target hours that do not exist or happen twice (DST).
    """
    return (
        features.with_columns((pl.col("last_hour") + HOUR).alias("origin"))
        .filter(
            pl.col("origin").is_between(first, last)
            & pl.col("last_hour_observed")
            & ~pl.col("target_dst_irregular")
        )
        .sort("origin", "zone", "horizon")
    )


def run(
    conn,
    catalog,
    *,
    max_backfill: timedelta = timedelta(days=7),
    model_name: str = registry.MODEL_NAME,
) -> dict:
    """One scoring pass; returns a summary. Raises NotDue when there is nothing to do."""
    champion = registry.get_champion(mlflow.MlflowClient(), model_name)
    if champion is None:
        raise NotDue(f"{model_name} has no @{registry.CHAMPION} yet")
    data_end = sources.mart_data_end(conn)
    if data_end is None:
        raise NotDue("Gold mart_demand_zone_hourly is empty")

    table = store.ensure_table(catalog)
    last_scored = store.last_origin(table, since=data_end - max_backfill)

    # Bounded read: enough history for the oldest origin this run could score
    load_start = data_end - max_backfill - LAG_WARMUP
    pickups = sources.load_mart_pickups(conn, load_start).filter(pl.col("hour") < data_end)
    if pickups.is_empty():
        raise NotDue(f"no complete hour in Gold since {load_start}")
    history_start = max(load_start, pickups["hour"].min())
    first, last = origins_to_score(data_end, last_scored, history_start, max_backfill)
    log.info("Scoring origins %s .. %s with v%s", first, last, champion.version)

    zones = sources.load_dim_zones(conn)
    grid, missing = ft.mask_missing_hours(ft.build_grid(pickups, zones, history_start, data_end))
    if missing:
        log.warning("%d hours missing in Gold (ingestion gaps) since %s", len(missing), load_start)
    rows = select_origins(ft.build_features(grid, zones), first, last)
    if rows.is_empty():
        raise NotDue(f"no origin in {first} .. {last} has a complete last hour")

    started = time.monotonic()
    # By version, not alias: the alias may move while this job runs
    model = mlflow.pyfunc.load_model(f"models:/{model_name}/{champion.version}")
    forecast = model.predict(ft.to_model_input(rows))
    out = rows.select("zone", "origin", "horizon", "target_hour").with_columns(
        pl.Series("forecast", forecast, dtype=pl.Float64),
        pl.lit(model_name).alias("model_name"),
        pl.lit(champion.version).alias("model_version"),
        pl.lit(datetime.now(UTC)).alias("created_at"),
    )
    store.write(table, out.to_arrow(), first, last)

    n_origins = out["origin"].n_unique()
    skipped = int((last - first) / HOUR) + 1 - n_origins
    summary = {
        "table": store.TABLE,
        "model_version": champion.version,
        "first_origin": first,
        "last_origin": last,
        "origins": n_origins,
        "origins_skipped_gap": skipped,
        "rows": out.height,
        "seconds": round(time.monotonic() - started, 1),
    }
    log.info("Wrote %d forecasts for %d origins", out.height, n_origins)
    return summary
