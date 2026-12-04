"""Retrain the demand model on the lakehouse and promote it only when it is better.

Run by the Airflow DAG demand_model_retrain every hour; most runs end right away:

1. Due?      Only when the lakehouse holds at least `retrain_every` of hours the
             champion has never seen. Driven by the data, not the wall clock: the
             simulator replays 60x faster than real time.
2. Data      Gold mart_demand_zone_hourly over a rolling window, checked for gaps.
3. Holdout   The hours after the champion's training data (at most `holdout`): both
             models are scored on data neither has seen, against the same baselines.
4. Train     Challenger with early stopping on the 2 weeks before the holdout, then
             refit on every hour with the same number of trees.
5. Register  Always as a new version with alias `challenger`; alias `champion` moves
             to it only when it is at least as good as the champion AND beats the best
             baseline by the configured margin.
"""

from __future__ import annotations

import logging
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta

import lightgbm as lgb
import mlflow
import numpy as np
import pandas as pd
import polars as pl

from demand_forecast import features as ft
from demand_forecast import model as dm
from demand_forecast import registry, sources
from demand_forecast.registry import Champion

log = logging.getLogger(__name__)

# Same settings as the v0 notebook; the number of trees comes from early stopping
LGB_PARAMS = {
    "objective": "tweedie",
    "tweedie_variance_power": 1.2,
    "metric": "l1",
    "learning_rate": 0.05,
    "num_leaves": 127,
    "min_data_in_leaf": 200,
    "feature_fraction": 0.8,
    "bagging_fraction": 0.8,
    "bagging_freq": 1,
    "lambda_l2": 1.0,
    "verbosity": -1,
    "seed": 42,
}
MAX_ROUNDS = 3000
# Lags reach 4 weeks back: load that much more than the training window
LAG_WARMUP = timedelta(days=29)


@dataclass(frozen=True)
class RetrainConfig:
    window: timedelta = timedelta(days=365)
    retrain_every: timedelta = timedelta(days=7)
    # Enough for the 4-week lags, early stopping and a holdout
    min_history: timedelta = timedelta(days=56)
    holdout: timedelta = timedelta(days=14)
    early_stopping: timedelta = timedelta(days=14)
    # The challenger must beat the best baseline by this much (same gate as v0)...
    min_gain_vs_baseline: float = 0.10
    # ...and not be worse than the champion by more than this (0 = at least as good)
    max_loss_vs_champion: float = 0.0
    # Ingestion gaps (hours with no pickup anywhere) are masked as missing data; past
    # this share of the window the data is too broken to train on
    max_missing_share: float = 0.10


class NotDue(Exception):
    """Nothing to do this run: not enough new data, or not enough history yet."""


class DataError(Exception):
    """The training data fails a check; training would produce a misleading model."""


# ---------- Decisions (pure functions) ----------


def retrain_due(data_end: datetime | None, champion: Champion | None, every: timedelta) -> str:
    """Why a retrain is due; raises NotDue otherwise."""
    if data_end is None:
        raise NotDue("Gold mart_demand_zone_hourly is empty")
    if champion is None:
        return "no champion yet"
    new_data = data_end - champion.data_end
    if new_data < every:
        raise NotDue(
            f"{max(new_data, timedelta(0))} of new data since champion v{champion.version} "
            f"(data up to {champion.data_end}); retrain after {every}"
        )
    return f"{new_data} of new data since champion v{champion.version}"


# Below this much unseen data (only possible with --force), the holdout falls back to the
# usual window even though the champion trained on part of it
MIN_UNSEEN = timedelta(days=1)


def holdout_start(
    data_end: datetime, champion: Champion | None, holdout: timedelta
) -> tuple[datetime, bool]:
    """Start of the scoring window, and whether the champion has never seen it.

    Normally the recent hours after the champion's training data. When there are too
    few of them, the last `holdout` hours: the champion has seen some, which favours it,
    so a challenger promoted on that window is still at least as good.
    """
    start = data_end - holdout
    if champion is None:
        return start, True
    if data_end - champion.data_end < MIN_UNSEEN:
        return start, False
    return max(start, champion.data_end), True


def promotion(
    challenger_wape: float,
    champion_wape: float | None,
    baseline_wape: float,
    cfg: RetrainConfig,
) -> tuple[bool, str]:
    """Whether the challenger becomes champion, and why."""
    gain = 1 - challenger_wape / baseline_wape
    if gain < cfg.min_gain_vs_baseline:
        vs = f"{gain:.1%} better than" if gain >= 0 else f"{-gain:.1%} worse than"
        return False, f"{vs} the best baseline (needs {cfg.min_gain_vs_baseline:.0%} better)"
    if champion_wape is not None and challenger_wape > champion_wape * (
        1 + cfg.max_loss_vs_champion
    ):
        return False, f"WAPE {challenger_wape:.4f} is worse than the champion's {champion_wape:.4f}"
    vs = "no champion" if champion_wape is None else f"champion {champion_wape:.4f}"
    return True, f"WAPE {challenger_wape:.4f} ({vs}), {gain:.1%} better than the best baseline"


def check_data(history: timedelta, missing_share: float, cfg: RetrainConfig) -> None:
    # A short history is the normal state after a lakehouse reset: wait for it (skipped
    # runs), do not fail and alert every hour until it has grown
    if history < cfg.min_history:
        raise NotDue(f"only {history} of history in Gold, need {cfg.min_history}")
    if missing_share > cfg.max_missing_share:
        raise DataError(
            f"{missing_share:.1%} of the hours are missing (no pickup anywhere in the city), "
            f"more than {cfg.max_missing_share:.0%}"
        )


# ---------- Training ----------


def _dataset(X: pd.DataFrame, y: np.ndarray) -> lgb.Dataset:
    return lgb.Dataset(X, y, categorical_feature=dm.CATEGORICAL)


def _wapes(scored: pd.DataFrame, columns: dict[str, str], by: str | None = None) -> pd.DataFrame:
    # Every method is scored on the same rows: a baseline that reads a missing hour has
    # no forecast for that row
    scored = scored.dropna(subset=list(columns.values()))
    groups = [("all", scored)] if by is None else scored.groupby(by, observed=True)
    return pd.DataFrame(
        {
            key: {name: ft.wape(g["target"], g[col]) for name, col in columns.items()}
            for key, g in groups
        }
    ).T


def run(
    conn, cfg: RetrainConfig, *, force: bool = False, model_name: str = registry.MODEL_NAME
) -> dict:
    """One retrain attempt; returns a summary. Raises NotDue when there is nothing to do."""
    client = mlflow.MlflowClient()
    champion = registry.get_champion(client, model_name)
    data_end = sources.mart_data_end(conn)
    try:
        reason = retrain_due(data_end, champion, cfg.retrain_every)
    except NotDue:
        if not (force and data_end is not None):
            raise
        reason = "forced"
    log.info("Retrain: %s (data up to %s)", reason, data_end)

    # ---- Data ----
    window_start = data_end - cfg.window
    load_start = window_start - LAG_WARMUP
    pickups = sources.load_mart_pickups(conn, load_start).filter(pl.col("hour") < data_end)
    if pickups.is_empty():
        raise DataError("no pickups in the training window")
    zones = sources.load_dim_zones(conn)
    first_hour = pickups["hour"].min()
    # The grid starts at the first data so a short history is not padded with zeros
    grid_start = max(load_start, first_hour)
    grid, missing = ft.mask_missing_hours(ft.build_grid(pickups, zones, grid_start, data_end))
    if missing:
        log.warning(
            "%d hours missing in Gold (ingestion gaps), from %s to %s",
            len(missing),
            missing[0],
            missing[-1],
        )
    check_data(data_end - first_hour, len(missing) / grid["hour"].n_unique(), cfg)

    usable = ft.build_features(grid, zones).filter(
        pl.col("target").is_not_null()
        # The newest known hour itself must not be a gap: the recent state would be made up
        & pl.col("last_hour_observed")
        & ~pl.col("target_dst_irregular")
        & (pl.col("target_hour") >= max(window_start, first_hour + LAG_WARMUP))
        & (pl.col("target_hour") < data_end)
    )
    plain = ft.to_model_input(usable)
    X, y = dm.prepare(plain), usable["target"].to_numpy().astype(float)
    target_hour = usable["target_hour"].to_numpy()
    log.info("%d rows from %s to %s", len(y), usable["target_hour"].min(), data_end)

    # ---- Holdout: hours the champion has never seen ----
    scoring_start, unseen = holdout_start(data_end, champion, cfg.holdout)
    stop_start = scoring_start - cfg.early_stopping
    fit = target_hour < np.datetime64(stop_start)
    stop = (target_hour >= np.datetime64(stop_start)) & (target_hour < np.datetime64(scoring_start))
    holdout = target_hour >= np.datetime64(scoring_start)
    if not (fit.any() and stop.any() and holdout.any()):
        raise DataError(
            f"not enough rows to train before {stop_start} and score from {scoring_start}"
        )

    started = time.monotonic()
    challenger = lgb.train(
        LGB_PARAMS,
        _dataset(X[fit], y[fit]),
        num_boost_round=MAX_ROUNDS,
        valid_sets=[_dataset(X[stop], y[stop])],
        callbacks=[lgb.early_stopping(100, verbose=False)],
    )
    rounds = challenger.best_iteration
    log.info("Challenger: %d trees in %.0fs", rounds, time.monotonic() - started)

    scored = (
        usable.filter(pl.Series(holdout))
        .select("zone", "borough", "horizon", "target", *ft.BASELINES.values())
        .to_pandas()
    )
    scored["challenger"] = challenger.predict(X[holdout], num_iteration=rounds)
    columns = {"challenger": "challenger", **ft.BASELINES}
    if champion is not None:
        champion_model = mlflow.pyfunc.load_model(f"models:/{model_name}@{registry.CHAMPION}")
        scored["champion"] = champion_model.predict(plain[holdout])
        columns["champion"] = "champion"
    overall = _wapes(scored, columns).loc["all"]
    best_baseline = overall[list(ft.BASELINES)].idxmin()
    champion_wape = overall.get("champion")
    promote, decision = promotion(overall["challenger"], champion_wape, overall[best_baseline], cfg)
    if not unseen:
        decision += " (holdout overlaps the champion's training data)"
    log.info("Holdout from %s: %s -> %s", scoring_start, overall.round(4).to_dict(), decision)

    # ---- Final model on every hour, same number of trees ----
    started = time.monotonic()
    final = lgb.train(LGB_PARAMS, _dataset(X, y), num_boost_round=rounds)
    log.info("Final model on %d rows in %.0fs", len(y), time.monotonic() - started)

    by_horizon = _wapes(scored, columns, "horizon")
    version = registry.log_model_version(
        booster=final,
        example=plain.head(5),
        run_name=f"retrain-{data_end:%Y%m%d-%H%M}",
        data_end=data_end,
        params={
            **LGB_PARAMS,
            "num_boost_round": rounds,
            "train_target_start": str(usable["target_hour"].min()),
            "train_target_end": str(usable["target_hour"].max()),
            "train_rows": len(y),
            "holdout_start": str(scoring_start),
            **{f"cfg_{k}": str(v) for k, v in asdict(cfg).items()},
        },
        metrics={
            "holdout_wape": overall["challenger"],
            "best_baseline_wape": overall[best_baseline],
            "gain_vs_best_baseline": 1 - overall["challenger"] / overall[best_baseline],
            "missing_hours": len(missing),
            **({"champion_holdout_wape": champion_wape} if champion_wape is not None else {}),
            **{f"baseline_wape_{name}": overall[name] for name in ft.BASELINES},
            **{f"holdout_wape_h{h}": v for h, v in by_horizon["challenger"].items()},
        },
        tags={
            "trigger": reason,
            "promoted": str(promote),
            "decision": decision,
            "best_baseline": best_baseline,
            "compared_with": f"v{champion.version}" if champion else "none",
        },
        documents={
            "feature_contract.json": registry.feature_contract(
                zones["zone"].to_list(), list(ft.HORIZONS)
            ),
        },
        tables={
            "holdout/wape_by_horizon": by_horizon,
            "holdout/wape_by_borough": _wapes(scored, columns, "borough"),
        },
        description=f"Retrained on Gold up to {data_end}. {decision}.",
        model_name=model_name,
    )
    registry.set_alias(registry.CHALLENGER, version, model_name)
    if promote:
        registry.set_alias(registry.CHAMPION, version, model_name)
    log.info("Registered %s v%s%s", model_name, version, " as champion" if promote else "")
    return {
        "version": version,
        "promoted": promote,
        "decision": decision,
        "data_end": data_end,
        "holdout_start": scoring_start,
        "wape": overall.round(4).to_dict(),
    }
