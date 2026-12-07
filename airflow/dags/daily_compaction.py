"""
### Daily compaction of the stream's files on S3

The trade writer and the candle writer add a small Parquet file to the lake every minute. Once a
UTC day is over, this DAG merges each day's files into one deduplicated `data.parquet`:

- **compact_trades**: `trades/date=<day>/` (bronze)
- **compact_candles**: `candles_live/date=<day>/` (silver)

Runs at 00:15 UTC for the day before; the writers flush every minute, so by then the day is
complete. Both are safe to re-run. To compact another day, trigger the DAG with `day` set.
"""

from datetime import UTC, datetime

from airflow.sdk import Param, dag
from airflow.timetables.trigger import CronTriggerTimetable

from common import DEFAULT_ARGS, ecs_task

# The `day` param, or else the day before the run (run_after is set for manual runs too).
DAY = "{{ params.day or (dag_run.run_after - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}"


@dag(
    schedule=CronTriggerTimetable("15 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"day": Param("", type="string", description="YYYY-MM-DD; empty = yesterday (UTC)")},
    tags=["s3", "compaction"],
    doc_md=__doc__,
)
def daily_compaction():
    ecs_task("compact_trades", "crypto_tracker.processing.trade_writer", "--compact", DAY)
    ecs_task("compact_candles", "crypto_tracker.processing.candle_writer", "--compact", DAY)


daily_compaction()
