"""
### Pipeline health, every 15 minutes

The streaming services run outside Airflow, so this DAG watches them:

- **kafka_consumer_lag**: every consumer group (candle-builder, candle-writer, trade-archiver)
  has a running member and is less than 100k messages behind.
- **live_candles_fresh**: the candle writer wrote a candle that closed in the last 10 minutes.
- **postgres_trades_fresh**: the trade archiver inserted BTCUSDT trades in the last 10 minutes.

A red run means a service is down or falling behind; the task log says which one.
"""

from datetime import UTC, datetime, timedelta

from airflow.providers.common.sql.operators.sql import SQLCheckOperator
from airflow.sdk import dag
from airflow.timetables.trigger import CronTriggerTimetable

from common import DEFAULT_ARGS, KAFKA, POSTGRES, project_task


@dag(
    schedule=CronTriggerTimetable("*/15 * * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=10),
    default_args={**DEFAULT_ARGS, "retries": 0},  # the next run is the retry
    tags=["monitoring"],
    doc_md=__doc__,
)
def pipeline_health():
    project_task("kafka_consumer_lag", f"crypto_tracker.health lag --bootstrap {KAFKA}")
    project_task("live_candles_fresh", "crypto_tracker.health freshness")
    # BTCUSDT trades every second, and filtering on it lets Postgres use the primary key.
    SQLCheckOperator(
        task_id="postgres_trades_fresh",
        conn_id=POSTGRES,
        sql="SELECT EXISTS (SELECT 1 FROM trades WHERE symbol = 'BTCUSDT' AND event_time > now() - interval '10 minutes')",
    )


pipeline_health()
