"""
### Candles, daily: wait for Binance → backfill + compact → check → publish

Runs once per finished UTC day (the run for 2026-12-04 starts at midnight on the 5th); the
day is the start of the run's data interval.

1. **binance_files_published** waits until Binance has published the day's official 1-minute
   file (usually a few hours after midnight), checking every 15 minutes without holding a
   worker slot.
2. **backfill_candles** downloads that day for every coin already in the lake (or the coins in
   the Airflow Variable `candle_symbols`, space separated).
3. **compact_live_candles** merges the day's small files from the stream into one.
4. **check_candles** runs the quality suite on the day. If an error-level check fails, the run
   stops here and the asset below is not updated (write → audit → publish).
5. **refresh_lake_views** updates `data/crypto.duckdb` and marks the `candles` asset as updated,
   which triggers the gold DAG.

Re-running a day is safe: every step skips or replaces what's already there. To fill past days:
`airflow backfill create --dag-id candles_daily --from-date 2026-11-01 --to-date 2026-12-01`.
"""

import urllib.error
import urllib.request
from datetime import UTC, datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

from common import CANDLES, DAY, DEFAULT_ARGS, PROJECT, PYTHON, project_task, refresh_lake_views

# Binance publishes every coin's daily file at about the same time; BTC stands in for all.
DAILY_FILE_URL = "https://data.binance.vision/data/spot/daily/klines/BTCUSDT/1m/BTCUSDT-1m-{day}.zip"

# The coins already in the lake, unless the Variable candle_symbols lists others.
BACKFILL_COMMAND = f"""
symbols="{{{{ var.value.get('candle_symbols', '') }}}}"
symbols="${{symbols:-$(ls data/candles | sed 's/^symbol=//')}}"
exec {PYTHON} -m crypto_tracker.backfill $symbols --since {DAY}
"""


@dag(
    # One run per day, at midnight UTC, for the day that just ended.
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lake", "candles", "silver"],
    doc_md=__doc__,
)
def candles_daily():
    @task.sensor(poke_interval=15 * 60, timeout=18 * 3600, mode="reschedule")
    def binance_files_published(**context) -> bool:
        request = urllib.request.Request(DAILY_FILE_URL.format(day=context["data_interval_start"].date()), method="HEAD")
        try:
            with urllib.request.urlopen(request, timeout=30):
                return True
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return False  # not published yet: poke again later
            raise

    backfill = BashOperator(task_id="backfill_candles", bash_command=BACKFILL_COMMAND, cwd=PROJECT)
    compact = project_task("compact_live_candles", f"crypto_tracker.processing.candle_writer --compact {DAY}")
    # No retries: a failed check needs a person (or a later backfill), not the same data again.
    check = project_task("check_candles", f"crypto_tracker.quality candles --date {DAY}", retries=0)
    publish = refresh_lake_views(outlets=[CANDLES])

    binance_files_published() >> backfill
    [backfill, compact] >> check >> publish


candles_daily()
