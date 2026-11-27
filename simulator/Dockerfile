FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.5.11 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1 \
    SIMULATOR_DATA_DIR=/data

WORKDIR /app

# Install dependencies first so they are cached across source changes
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src ./src
COPY run.sh ./
RUN uv sync --frozen --no-dev && chmod +x run.sh

ENV PATH="/app/.venv/bin:$PATH"

ENTRYPOINT ["./run.sh"]
