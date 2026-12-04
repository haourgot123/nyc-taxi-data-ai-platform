# Deploy

The same command installs the stack the first time and updates it afterwards:

```bash
make deploy
```

It runs [scripts/deploy.sh](../scripts/deploy.sh): check tools and `.env` → build or
pull images → `docker compose up` and wait for health checks → register the Lakekeeper
warehouse, both Kafka Connect connectors and the Superset dashboards → print status.
Every step is idempotent: a connector whose config did not change is not re-sent, so
it is not restarted.

## First install

1. Host tools: Docker with the compose plugin, `git`, `make`, `curl`, `jq`, `envsubst`
   (Ubuntu: `apt install make curl jq gettext-base`).
2. Clone the repo, then create `.env`:

   ```bash
   cp .env.example .env && chmod 600 .env
   ```

   Replace every `change-me` / `your-...` value (`make deploy` refuses to pull CI images
   while any is left). Keep a copy of these three somewhere safe: they cannot change
   after the first start, because data already written depends on them.

   | Variable | Why it is fixed |
   |---|---|
   | `KAFKA_CLUSTER_ID` | Formatted into the Kafka data volume |
   | `LAKEKEEPER_ENCRYPTION_KEY` | Decrypts the S3 credentials stored in the catalog |
   | `AIRFLOW_FERNET_KEY` | Decrypts Airflow connections |

3. `make deploy`
4. `make simulator` to start generating trips.

The Superset dashboards need the Gold tables, which the first `lakehouse_refresh` run
creates (every 30 min, or now with `make airflow-trigger DAG=lakehouse_refresh`). Run
`make deploy` again after that run, or only `make superset-bootstrap`.

## Updates

| Where | Images | Command |
|---|---|---|
| Laptop | Built locally, tagged `-local` | `make deploy` |
| Server | Built by CI, tagged with the git SHA | `IMAGE_PREFIX=ghcr.io/haourgot123/nyc-taxi-data-ai-platform IMAGE_TAG=<sha> make deploy` |

On the server the deployed `IMAGE_PREFIX` / `IMAGE_TAG` are written into `.env`, so a
later plain `make deploy` or `docker compose ...` keeps the same images. To roll back,
deploy an older SHA the same way.

## Day to day

`make` (or `make help`) lists every command.

| Command | What it does |
|---|---|
| `make status` | Containers + connector states; non-zero exit if anything is unhealthy |
| `make simulator` | Start the trip simulator |
| `make up-<group>` / `stop-<group>` | Start (and wait until healthy) or stop one group of services |
| `make logs-<group>` / `ps-<group>` / `restart-<group>` | Follow its logs, list its containers, restart them |
| `make airflow-trigger DAG=lakehouse_refresh` | Run the Bronze → Silver → Gold refresh now |

Groups: `source` (Postgres), `kafka`, `connect` (Debezium + Iceberg sink), `lakehouse`
(Lakekeeper + Trino), `superset`, `airflow`, `mlflow`, `monitoring`. `up-<group>` also
starts what the group depends on (`up-connect` starts Postgres and Kafka); `stop-<group>`
stops only that group and keeps containers and volumes.

## MLflow

Tracking server and model registry at `http://localhost:${MLFLOW_PORT}` (5050 by default:
macOS keeps 5000 for AirPlay). Runs and model versions live in the `mlflow-db` Postgres;
model files go to `s3://<LAKEHOUSE_BUCKET>/mlflow/` through the server, so clients only need
the tracking URL, never AWS keys. The deployed demand model is
`models:/zone_demand_forecast@champion`.

The first version comes from [notebook/demand_forecast_v0.ipynb](../notebook/demand_forecast_v0.ipynb)
(LightGBM on TLC 2025, rolling-origin backtest, registered as `@champion` if it beats the
baselines by 10%). It uses the [demand-forecast/](../demand-forecast/) package, so it builds
features and registers the model exactly like the retrain job. On a new server whose
registry is empty, either let the retrain DAG create the first champion once Gold holds 56
days, or register it from the notebook (about 2.5 hours, mostly the backtest):

```bash
cd notebook
uv sync                                   # macOS: brew install libomp (LightGBM)
uv run python download_tlc.py --start 2025-01 --end 2025-12
# From a laptop, reach the server's MLflow first: ssh -L 5050:localhost:5050 <server>
# Open the notebook in VS Code / Jupyter with the notebook/.venv kernel and run all cells,
# or headless (MLFLOW_TRACKING_URI overrides http://localhost:5050):
uv run --with nbconvert jupyter nbconvert --to notebook --execute --inplace \
  --ExecutePreprocessor.timeout=-1 demand_forecast_v0.ipynb
```

### Retraining

The `demand_model_retrain` Airflow DAG checks every hour (at :15) whether Gold
`mart_demand_zone_hourly` holds at least 7 days of hours the champion has never seen. The
check follows the data, not the clock: the simulator replays faster than real time, so a
calendar schedule would retrain too often or too rarely. When nothing is due the task ends
**skipped** (the job exits with code 99), so a skipped run is the normal case.

When it is due, the `demand-forecast train` job (image `demand-forecast`, built from
[demand-forecast/](../demand-forecast/)):

1. trains a challenger on the last 365 days of the mart (it needs at least 56 days);
2. scores the challenger, the champion and the baselines on the unseen hours (up to 14 days);
3. registers the challenger as a new version with alias `@challenger`, and moves
   `@champion` to it only if it is at least as good as the champion **and** 10% better
   than the best baseline. The run's `decision` tag says why.

Hours with no pickup anywhere in the city (ingestion gaps) are never used as targets;
features that read them use the same hour of an earlier week instead. The job fails if
more than 10% of the hours are missing.

```bash
make demand-retrain                 # same as the DAG, from the host
make demand-retrain ARGS=--force    # train even without a week of new data
make demand-test                    # unit tests in the image
```

Trigger with `force` from the Airflow UI (Trigger DAG w/ config: `{"force": true}`) to do
the same there. After a lakehouse reset, the first retrain waits until Gold holds 56 days
of history and a week past the champion's `data_end` tag; until then runs end skipped.
Only broken data (more than 10% of the hours missing) fails the task.

### Forecasts (batch scoring)

There is no model server: the forecast is the same for every driver and changes once an
hour, so it is computed once and stored. After every `lakehouse_refresh` whose quality
checks pass, its `gold_published` task updates the `lakehouse://gold/mart_demand_zone_hourly`
asset, which starts the `demand_forecast_predict` DAG. The `demand-forecast predict` job
then forecasts, with the current `@champion`, every origin hour not scored yet (at most
the last 7 days) and writes them to the Iceberg table `ml.demand_forecast`:

| column | meaning |
|---|---|
| `zone` | pickup zone (join `gold.dim_zone.location_id`) |
| `origin` | forecast made at the start of this hour, from every hour before it |
| `horizon` | 1..6; `target_hour = origin + (horizon - 1) h` |
| `target_hour` | the hour being forecast (NYC wall-clock, like Gold) |
| `forecast` | expected valid pickups |
| `model_name`, `model_version` | registry version that made it |
| `created_at` | when the row was written (UTC) |

A run with nothing new ends **skipped** (exit code 99). Re-running a range replaces it,
so a retry never duplicates rows. Origins whose last hour is an ingestion gap get no
forecast. The daily `iceberg_maintenance` compacts the table.

```bash
make demand-predict                 # same as the DAG, from the host
```

Superset dashboard **NYC Taxi · Demand Forecast** (`/superset/dashboard/nyc-taxi-forecast/`,
created by `make superset-bootstrap` like the others) shows both sides:

- *Where cars will be needed*: city totals for the next hour / 6 hours, the newest run
  (origin, model version), a zone map and a heatmap of the 20 busiest zones hour by hour
  (colour ranks each zone's own hours, so it shows when each zone peaks).
- *Can the forecast be trusted?* (last 30 days of hours that have happened): model WAPE
  against the same-hour-last-week baseline, bias, actual vs forecast for the city, WAPE
  per day and per horizon, accuracy by borough, and which model version made which runs.

The same queries by hand (Trino / SQL Lab):

```sql
SELECT * FROM ml.demand_forecast
WHERE origin = (SELECT max(origin) FROM ml.demand_forecast);

WITH actual AS (
  SELECT location_id AS zone,
         date_add('hour', trip_hour, CAST(trip_date AS timestamp)) AS hour, pickups
  FROM gold.mart_demand_zone_hourly
)
SELECT f.horizon,
       sum(abs(f.forecast - coalesce(a.pickups, 0))) / sum(coalesce(a.pickups, 0)) AS wape
FROM ml.demand_forecast f
LEFT JOIN actual a ON a.zone = f.zone AND a.hour = f.target_hour
WHERE f.target_hour < (SELECT max(hour) FROM actual)
GROUP BY 1 ORDER BY 1;
```

With the simulator at 60x, one 30-minute refresh brings about 30 simulated hours, so each
run backfills about 30 origins and the newest forecast is always behind the simulator's
clock. At real-time speed the newest origin is at most one refresh old.
