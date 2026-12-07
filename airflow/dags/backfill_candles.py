"""
### Backfill historical candles into S3

Downloads Binance's official 1-minute candles for the top coins into `candles/` (bronze), from
monthly and daily files plus the REST API for the last hours. Files already in the lake are
skipped, so a re-run only fetches what's new.

Runs **once**, as soon as Airflow first sees it, and never on a schedule after that. Trigger it
by hand to fetch again, e.g. with `since` = `2026-11` for recent months only.
"""

from datetime import UTC, datetime, timedelta

from airflow.sdk import Param, dag

from common import DEFAULT_ARGS, ecs_task


@dag(
    schedule="@once",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    is_paused_upon_creation=False,
    default_args=DEFAULT_ARGS,
    params={
        "top": Param(10, type="integer", minimum=1, description="how many of the top coins by volume"),
        "since": Param("", type="string", description="YYYY-MM or YYYY-MM-DD; empty = full history"),
    },
    tags=["s3", "backfill"],
    doc_md=__doc__,
)
def backfill_candles():
    ecs_task("backfill_candles", "crypto_tracker.backfill.candles",
             "--top", "{{ params.top }}", "--since", "{{ params.since }}",
             execution_timeout=timedelta(hours=3))


backfill_candles()
