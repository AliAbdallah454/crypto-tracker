"""Shared pieces of the crypto DAGs (not a DAG itself)."""

from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset

PROJECT = "/opt/crypto"  # the project folder inside the containers (code, data/, csv-data/)
PYTHON = f"{PROJECT}/.venv/bin/python"  # the project's own environment, separate from Airflow's
POSTGRES = "crypto_postgres"  # Airflow connection to the trades database (docker-compose.airflow.yml)
KAFKA = "kafka:29092"
LAKE_VIEWS_POOL = "lake_views"  # one slot: data/crypto.duckdb allows a single writer

# Assets are the lake tables. A task that lists one in `outlets` marks it as updated when it
# succeeds, and DAGs scheduled on that asset run next.
CANDLES = Asset(name="candles", uri=f"file://{PROJECT}/data/candles")
ELON_POSTS = Asset(name="elon_posts", uri=f"file://{PROJECT}/data/elon_posts")
MENTION_IMPACT = Asset(name="mention_impact", uri=f"file://{PROJECT}/data/gold/mention_impact.parquet")

# The UTC day a daily run processes: the start of its data interval. Not `ds`, which is the
# logical date and, for a manual run, is the moment it was triggered rather than the day.
DAY = "{{ data_interval_start | ds }}"
DAY_NODASH = "{{ data_interval_start | ds_nodash }}"

DEFAULT_ARGS = {
    "owner": "crypto",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def project_task(task_id: str, command: str, **kwargs) -> BashOperator:
    """Run one of the project's modules (`python -m <command>`) from the project folder."""
    return BashOperator(task_id=task_id, bash_command=f"{PYTHON} -m {command}", cwd=PROJECT, **kwargs)


def refresh_lake_views(**kwargs) -> BashOperator:
    """Rewrite data/crypto.duckdb so `duckdb data/crypto.duckdb` sees new tables (e.g. gold)."""
    return project_task("refresh_lake_views", "crypto_tracker.lake", pool=LAKE_VIEWS_POOL, retries=3,
                        retry_delay=timedelta(minutes=1), **kwargs)
