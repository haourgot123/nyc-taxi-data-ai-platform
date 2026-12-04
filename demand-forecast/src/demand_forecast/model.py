"""The model contract: input columns, dtype handling and the MLflow pyfunc wrapper.

Kept apart from features (Polars, holidays) so that loading the model to
score only needs pandas + LightGBM. MLflow packages this package with the model
(code_paths), so a forecast job gets exactly the code the model was trained with.

Callers pass plain columns (zone as an integer, borough as a string, flags as
booleans). Converting them to the dtypes LightGBM was trained on happens here, in
`prepare`, for training and scoring alike.
"""

from __future__ import annotations

import lightgbm as lgb
import mlflow.pyfunc
import pandas as pd

FEATURES = [
    "zone",
    "borough",
    "service_zone",
    "is_airport",
    "horizon",
    "hour",
    "day_of_week",
    "is_weekend",
    "is_holiday",
    "lag_0",
    "lag_1",
    "lag_2",
    "mean_3h",
    "mean_24h",
    "trend_vs_last_week",
    "borough_lag_0",
    "city_lag_0",
    "seasonal_24h",
    "seasonal_168h",
    "seasonal_336h",
    "seasonal_504h",
    "seasonal_672h",
    "seasonal_mean_4w",
]
CATEGORICAL = ["zone", "borough", "service_zone"]
BOOLEAN = ["is_airport", "is_weekend", "is_holiday"]


def prepare(model_input: pd.DataFrame) -> pd.DataFrame:
    """Plain feature columns -> the frame LightGBM expects (categories, 0/1 flags).

    The category codes need not match the training ones: LightGBM stores the training
    categories in the model and re-maps the input onto them when predicting.
    """
    frame = model_input[FEATURES].copy()
    for col in CATEGORICAL:
        frame[col] = frame[col].astype("category")
    for col in BOOLEAN:
        frame[col] = frame[col].astype("int8")
    return frame


class ZoneDemandModel(mlflow.pyfunc.PythonModel):
    """Expected pickups per (zone, origin, horizon) row; input = plain FEATURES columns."""

    def load_context(self, context) -> None:
        # Native LightGBM text format: no pickle, readable by any LightGBM version >= the
        # training one
        self.booster = lgb.Booster(model_file=context.artifacts["booster"])

    def predict(self, context, model_input: pd.DataFrame, params=None):
        return self.booster.predict(prepare(model_input))
