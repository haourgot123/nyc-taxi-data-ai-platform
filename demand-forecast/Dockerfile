# Demand model jobs (retrain, batch forecasts). Started by Airflow (DockerOperator)
# or by hand: docker compose run --rm demand-forecast train | predict
# Same Python as notebook/.python-version: a registered model is unpickled with the
# Python it was saved with (MLflow warns when they differ)
ARG PYTHON_VERSION=3.13
FROM python:${PYTHON_VERSION}-slim

# LightGBM's Linux wheel links against the GNU OpenMP runtime
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*
# uv from PyPI (pinned): installs exactly the versions in uv.lock
ARG UV_VERSION=0.12.13
RUN pip install --no-cache-dir "uv==${UV_VERSION}"

WORKDIR /opt/demand-forecast
# No cache: it would stay in the image layer
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never UV_NO_CACHE=1
# Dependencies first: this layer is reused while only the code changes
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project
COPY src ./src
COPY tests ./tests
RUN uv sync --frozen
ENV PATH="/opt/demand-forecast/.venv/bin:$PATH"

# Never run as root. HOME is needed by MLflow / LightGBM for temporary files
RUN useradd --uid 1000 --create-home demand
USER demand
ENTRYPOINT ["demand-forecast"]
