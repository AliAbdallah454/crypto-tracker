"""
### Elon posts: CSV → Parquet → check → publish

Converts the downloaded dataset in `csv-data/` into the `elon_posts` table of the lake. It has no
schedule: trigger it by hand after dropping a new export into `csv-data/`. Publishing the
`elon_posts` asset triggers the gold DAG.

The live X poller, once it exists, would get its own scheduled DAG writing to
`data/elon_posts_live/`, publishing the same asset.
"""

from datetime import UTC, datetime

from airflow.sdk import dag

from common import DEFAULT_ARGS, ELON_POSTS, project_task, refresh_lake_views


@dag(
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["lake", "posts", "silver"],
    doc_md=__doc__,
)
def elon_posts_import():
    convert = project_task("convert_csv_to_parquet", "crypto_tracker.backfill.elon_posts")
    check = project_task("check_posts", "crypto_tracker.quality posts", retries=0)
    publish = refresh_lake_views(outlets=[ELON_POSTS])

    convert >> check >> publish


elon_posts_import()
