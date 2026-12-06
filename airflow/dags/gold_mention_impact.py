"""
### Gold: mention impact

Rebuilds `data/gold/mention_impact.parquet` (every Elon post that mentions BTC or DOGE, with the
price 5 days before through 5 days after) whenever one of its inputs changes: it is scheduled on
the `candles` and `elon_posts` assets instead of a clock, so it runs right after the daily
candles are published, or after a new posts import.
"""

from datetime import UTC, datetime

from airflow.sdk import dag

from common import CANDLES, DEFAULT_ARGS, ELON_POSTS, MENTION_IMPACT, project_task, refresh_lake_views


@dag(
    schedule=CANDLES | ELON_POSTS,  # either one updated -> rebuild
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["lake", "gold"],
    doc_md=__doc__,
)
def gold_mention_impact():
    build = project_task("build_mention_impact", "crypto_tracker.gold.mention_impact")
    check = project_task("check_gold", "crypto_tracker.quality gold", retries=0)
    publish = refresh_lake_views(outlets=[MENTION_IMPACT])

    build >> check >> publish


gold_mention_impact()
