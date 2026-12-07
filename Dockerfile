# The whole project in one image. Every ECS service and every Airflow task runs this image with
# its own command, e.g. ["python", "-m", "crypto_tracker.processing.trade_writer"].
#
#   docker build -t crypto-tracker .
#   docker run --rm -e KAFKA_BOOTSTRAP=host.docker.internal:9092 crypto-tracker \
#       python -m crypto_tracker.processing.candles

FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/app/.venv \
    PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

RUN useradd --create-home --uid 1000 app
WORKDIR /app

# Dependencies first, so a code change doesn't reinstall them.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

USER app
# DuckDB downloads extensions on first use; bake httpfs (S3 access) into the image instead.
RUN python -c "import duckdb; duckdb.execute('INSTALL httpfs')"

CMD ["python", "-m", "crypto_tracker.lake"]
