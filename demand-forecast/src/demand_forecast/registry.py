"""MLflow registry helpers shared by the notebook (v0) and the retrain job.

Every version of the model is logged the same way, so any two versions can be
compared: the backtest scores, the feature contract, the training inputs and the
`data_end` tag (end of the hours it was trained on), which drives retraining.
"""

from __future__ import annotations

import json
import tempfile
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

import lightgbm as lgb
import mlflow
import numpy as np
import pandas as pd
from mlflow import MlflowClient
from mlflow.exceptions import MlflowException
from mlflow.models import infer_signature

import demand_forecast
from demand_forecast import model as dm

MODEL_NAME = "zone_demand_forecast"
CHAMPION = "champion"
CHALLENGER = "challenger"
DATA_END_TAG = "data_end"


@dataclass(frozen=True)
class Champion:
    version: str
    # End (exclusive) of the hours the champion was trained on: newer hours are data it
    # has never seen, so they are where it can be compared fairly with a challenger
    data_end: datetime


def get_champion(client: MlflowClient, model_name: str = MODEL_NAME) -> Champion | None:
    try:
        version = client.get_model_version_by_alias(model_name, CHAMPION)
    except MlflowException as exc:
        if exc.error_code == "RESOURCE_DOES_NOT_EXIST":
            return None
        raise
    run = client.get_run(version.run_id)
    if DATA_END_TAG in run.data.tags:
        data_end = datetime.fromisoformat(run.data.tags[DATA_END_TAG])
    else:
        # v0 (notebook) logged the last target hour it trained on
        data_end = datetime.fromisoformat(run.data.params["train_target_end"]) + timedelta(hours=1)
    return Champion(version=version.version, data_end=data_end)


def log_model_version(
    *,
    booster: lgb.Booster,
    example: pd.DataFrame,
    run_name: str,
    data_end: datetime,
    params: dict,
    metrics: dict,
    tags: dict,
    documents: dict[str, dict],
    tables: dict[str, pd.DataFrame],
    description: str,
    model_name: str = MODEL_NAME,
) -> str:
    """Log one training run with its model and register it; returns the new version.

    `example` holds plain input rows (demand_forecast.features.to_model_input): the
    signature is inferred from it, so the registered model documents its input columns.
    """
    work = Path(tempfile.mkdtemp())
    booster_path = work / "booster.txt"
    booster.save_model(booster_path)
    signature = infer_signature(example, booster.predict(dm.prepare(example)))

    # One experiment per model: every version's run sits next to the others
    mlflow.set_experiment(model_name)
    with mlflow.start_run(run_name=run_name):
        mlflow.log_params(params)
        mlflow.log_metrics(metrics)
        mlflow.set_tags({**tags, DATA_END_TAG: data_end.isoformat()})
        for name, doc in documents.items():
            mlflow.log_dict(doc, name)
        for name, table in tables.items():
            mlflow.log_text(table.to_csv(), f"{name}.csv")
        info = mlflow.pyfunc.log_model(
            name="model",
            python_model=dm.ZoneDemandModel(),
            artifacts={"booster": str(booster_path)},
            # The package travels with the model: the wrapper loads with the exact code
            # it was trained with
            code_paths=[str(Path(demand_forecast.__file__).parent)],
            signature=signature,
            input_example=example,
            # Only what scoring needs
            pip_requirements=[
                f"lightgbm=={lgb.__version__}",
                f"pandas=={pd.__version__}",
                f"numpy=={np.__version__}",
                f"mlflow=={mlflow.__version__}",
            ],
            registered_model_name=model_name,
        )

    version = str(info.registered_model_version)
    MlflowClient().update_model_version(model_name, version, description=description)
    return version


def set_alias(alias: str, version: str, model_name: str = MODEL_NAME) -> None:
    MlflowClient().set_registered_model_alias(model_name, alias, version)


def feature_contract(zones: list[int], horizons: list[int]) -> dict:
    return {
        "features": dm.FEATURES,
        "categorical": dm.CATEGORICAL,
        "boolean": dm.BOOLEAN,
        "horizons": horizons,
        "zones": zones,
        "target": "valid pickups (silver.trips rules, refunds excluded) "
        "per zone and wall-clock hour",
        "origin": "forecast made at the start of hour T knowing every complete hour before T; "
        "horizon h covers the hour starting at T + (h - 1)h",
        "clock": "NYC wall-clock time without time zone (same as TLC / Silver)",
    }


def to_json(value) -> str:
    return json.dumps(value, default=str)
