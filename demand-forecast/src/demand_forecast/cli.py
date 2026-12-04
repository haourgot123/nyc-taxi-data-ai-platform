"""Command line entry point.

  demand-forecast train [--force]   retrain if due, register, maybe promote
  demand-forecast predict           forecast new origins into ml.demand_forecast

Settings come from the environment (set by compose / the Airflow DAGs):
  MLFLOW_TRACKING_URI   tracking server, e.g. http://mlflow:5000 (read by MLflow itself)
  TRINO_HOST / TRINO_PORT / TRINO_USER   read-only access to the lakehouse
  ICEBERG_REST_URI / LAKEHOUSE_WAREHOUSE / AWS_*   predict only: writing the forecasts

Exit codes: 0 = done, 99 = nothing to do (Airflow marks the task skipped),
anything else = failure.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import timedelta

from demand_forecast import predict, registry, retrain, sources, store

EXIT_NOT_DUE = 99


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="demand-forecast",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = parser.add_subparsers(dest="command", required=True)
    p_train = sub.add_parser(
        "train", help="retrain on the lakehouse if due, register, maybe promote"
    )
    p_train.add_argument("--force", action="store_true", help="train even if not enough new data")
    p_train.add_argument("--model-name", default=registry.MODEL_NAME)
    p_train.add_argument(
        "--window-days", type=int, default=365, help="training window (default 365)"
    )
    p_train.add_argument(
        "--retrain-every-days", type=int, default=7, help="new data needed (default 7)"
    )
    p_predict = sub.add_parser("predict", help="forecast every origin not scored yet")
    p_predict.add_argument("--model-name", default=registry.MODEL_NAME)
    p_predict.add_argument(
        "--max-backfill-hours",
        type=int,
        default=168,
        help="score at most this many past origins (default 168)",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    # MLflow logs every HTTP retry and environment detail at INFO: keep the job log readable
    logging.getLogger("mlflow").setLevel(logging.WARNING)
    # MLflow downloads model files in parallel and urllib3 warns about its pool size
    logging.getLogger("urllib3.connectionpool").setLevel(logging.ERROR)
    os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

    conn = sources.trino_connect(
        host=os.environ.get("TRINO_HOST", "trino"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user=os.environ.get("TRINO_USER", "demand-forecast"),
    )
    try:
        if args.command == "train":
            cfg = retrain.RetrainConfig(
                window=timedelta(days=args.window_days),
                retrain_every=timedelta(days=args.retrain_every_days),
            )
            summary = retrain.run(conn, cfg, force=args.force, model_name=args.model_name)
        else:
            summary = predict.run(
                conn,
                store.connect(),
                max_backfill=timedelta(hours=args.max_backfill_hours),
                model_name=args.model_name,
            )
    except retrain.NotDue as exc:
        logging.info("Not due: %s", exc)
        return EXIT_NOT_DUE
    print(registry.to_json(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main())
