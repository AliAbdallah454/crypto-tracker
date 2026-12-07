"""
### Import Elon Musk's posts into S3

1. **upload_csvs**: copies the downloaded dataset from the laptop (`csv-data/`) to
   `raw/elon_posts/` in the lake, untouched.
2. **convert_posts**: an ECS task turns them into typed Parquet in `elon_posts/` (bronze),
   replacing the previous import.

Runs **once**, as soon as Airflow first sees it, and never on a schedule after that. Trigger it
by hand after downloading a newer dataset.
"""

from datetime import UTC, datetime

from airflow.providers.amazon.aws.transfers.local_to_s3 import LocalFilesystemToS3Operator
from airflow.sdk import dag

from common import DEFAULT_ARGS, LAKE_BUCKET, ecs_task

CSV_DIR = "/opt/airflow/csv-data/elon_must_tweets_2010_2025_april"  # ./csv-data, mounted by docker compose
CSV_FILES = ["all_musk_posts.csv", "musk_quote_tweets.csv"]
RAW_PREFIX = "raw/elon_posts"


@dag(
    schedule="@once",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    is_paused_upon_creation=False,
    default_args=DEFAULT_ARGS,
    tags=["s3", "backfill"],
    doc_md=__doc__,
)
def backfill_elon_posts():
    uploads = [
        LocalFilesystemToS3Operator(
            task_id=f"upload_{name.removesuffix('.csv')}",
            filename=f"{CSV_DIR}/{name}",
            dest_bucket=LAKE_BUCKET,
            dest_key=f"{RAW_PREFIX}/{name}",
            replace=True,
        )
        for name in CSV_FILES
    ]
    convert = ecs_task("convert_posts", "crypto_tracker.backfill.elon_posts",
                       "--csv-dir", f"s3://{LAKE_BUCKET}/{RAW_PREFIX}")
    uploads >> convert


backfill_elon_posts()
