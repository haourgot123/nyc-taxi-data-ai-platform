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

| Command | What it does |
|---|---|
| `make status` | Containers + connector states; non-zero exit if anything is unhealthy |
| `make simulator` | Start the trip simulator |
| `make airflow-trigger DAG=lakehouse_refresh` | Run the Bronze → Silver → Gold refresh now |
