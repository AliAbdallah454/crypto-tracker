# Airflow plus this project, each in its own Python environment.
#
# Airflow pins hundreds of packages; installing the project into Airflow's environment would make
# the two fight over versions (pandas, duckdb, ...). So the project gets its own virtualenv in
# /opt/crypto/.venv, built from uv.lock exactly like on your laptop, and the DAGs run its modules
# with that venv's python. The DAGs themselves only need Airflow.
#
# Built by docker-compose.airflow.yml from the project folder (see .dockerignore).

FROM apache/airflow:3.4.0-python3.12

COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /usr/local/bin/uv

USER root
RUN mkdir -p /opt/crypto && chown airflow:0 /opt/crypto
USER airflow

WORKDIR /opt/crypto
ENV UV_PROJECT_ENVIRONMENT=/opt/crypto/.venv \
    UV_PYTHON=/usr/local/bin/python3 \
    UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1

# Dependencies first, so editing the code doesn't reinstall them.
COPY --chown=airflow:0 pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project
# The project itself, installed in editable mode: compose mounts ./src over /opt/crypto/src,
# so code changes are picked up without rebuilding the image.
COPY --chown=airflow:0 src ./src
RUN uv sync --frozen --no-dev

WORKDIR /opt/airflow
