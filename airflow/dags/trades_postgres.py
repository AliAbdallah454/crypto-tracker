"""
### Trades in Postgres: partitions, checks, daily stats, retention

Daily housekeeping for the `trades` table on EC2 (filled by the trade archiver), for the UTC day
that just finished, starting 10 minutes after midnight so the archiver's last batch is in:

- **create_upcoming_partitions**: creates the partitions for today and the next 3 days ahead of
  time, so the archiver never has to run DDL at midnight.
- **day_has_trades**: fails if the archiver wrote nothing for the day.
- **build_daily_stats**: a small gold table, `trades_daily_stats`: per coin, trades, volume,
  VWAP, buy share, low and high. Replaced per day, so re-runs are safe.
- **analyze_day**: refreshes the planner's statistics for the day's partition.
- **drop_expired_partitions**: drops partitions older than the Airflow Variable
  `trades_retention_days`. Off (0) unless you set it.
"""

from datetime import UTC, datetime, timedelta

from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
from airflow.sdk import dag
from airflow.timetables.interval import CronDataIntervalTimetable

from common import DAY, DAY_NODASH, DEFAULT_ARGS, POSTGRES

IN_DAY = "event_time >= '{{ data_interval_start }}' AND event_time < '{{ data_interval_end }}'"

# Same names and bounds as the archiver's (trade_archiver.partition_sql), so whichever comes first wins.
CREATE_PARTITIONS = """
DO $$
DECLARE d date;
BEGIN
    FOR d IN SELECT generate_series(0, 3) + (now() AT TIME ZONE 'UTC')::date LOOP
        EXECUTE format('CREATE TABLE IF NOT EXISTS %I PARTITION OF trades FOR VALUES FROM (%L) TO (%L)',
                       'trades_' || to_char(d, 'YYYYMMDD'), d || ' 00:00+00', (d + 1) || ' 00:00+00');
    END LOOP;
END $$;
"""

DAILY_STATS = [
    """
    CREATE TABLE IF NOT EXISTS trades_daily_stats (
        day           date         NOT NULL,
        symbol        text         NOT NULL,
        exchange      text         NOT NULL,
        trades        bigint       NOT NULL,
        volume        numeric      NOT NULL,  -- in the coin
        quote_volume  numeric      NOT NULL,  -- in the quote currency (USDT)
        vwap          numeric,                -- volume-weighted average price
        buy_share     numeric,                -- share of the volume where the taker bought
        low           numeric,
        high          numeric,
        built_at      timestamptz  NOT NULL DEFAULT now(),
        PRIMARY KEY (day, symbol, exchange)
    )
    """,
    f"DELETE FROM trades_daily_stats WHERE day = '{DAY}'",
    f"""
    INSERT INTO trades_daily_stats (day, symbol, exchange, trades, volume, quote_volume, vwap, buy_share, low, high)
    SELECT '{DAY}', symbol, exchange, count(*), sum(qty), sum(price * qty),
           sum(price * qty) / nullif(sum(qty), 0),
           sum(qty) FILTER (WHERE side = 'buy') / nullif(sum(qty), 0),
           min(price), max(price)
    FROM trades
    WHERE {IN_DAY}
    GROUP BY symbol, exchange
    """,
]

ANALYZE_DAY = f"""
DO $$
BEGIN
    IF to_regclass('trades_{DAY_NODASH}') IS NOT NULL THEN
        ANALYZE trades_{DAY_NODASH};
    END IF;
END $$;
"""

DROP_EXPIRED = r"""
DO $$
DECLARE
    keep_days int := {{ var.value.get('trades_retention_days', '0') | int }};
    part text;
BEGIN
    IF keep_days <= 0 THEN
        RAISE NOTICE 'retention is off (Variable trades_retention_days = 0)';
        RETURN;
    END IF;
    FOR part IN
        SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
        WHERE i.inhparent = 'trades'::regclass AND c.relname ~ '^trades_\d{8}$'
          AND to_date(right(c.relname, 8), 'YYYYMMDD') < (now() AT TIME ZONE 'UTC')::date - keep_days
    LOOP
        EXECUTE format('DROP TABLE %I', part);
        RAISE NOTICE 'dropped %', part;
    END LOOP;
END $$;
"""


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["postgres", "trades", "gold"],
    doc_md=__doc__,
)
def trades_postgres():
    # Waits until 10 minutes past the end of the day, without holding a worker slot.
    wait = TimeDeltaSensor(task_id="wait_for_last_trades", delta=timedelta(minutes=10), mode="reschedule",
                           poke_interval=60)
    create_partitions = SQLExecuteQueryOperator(task_id="create_upcoming_partitions", conn_id=POSTGRES,
                                                sql=CREATE_PARTITIONS)
    has_trades = SQLCheckOperator(task_id="day_has_trades", conn_id=POSTGRES, retries=0,
                                  sql=f"SELECT count(*) > 0 FROM trades WHERE {IN_DAY}")
    # Runs as one transaction: the day's stats are replaced all at once.
    daily_stats = SQLExecuteQueryOperator(task_id="build_daily_stats", conn_id=POSTGRES, sql=DAILY_STATS)
    analyze = SQLExecuteQueryOperator(task_id="analyze_day", conn_id=POSTGRES, sql=ANALYZE_DAY, autocommit=True)
    drop_expired = SQLExecuteQueryOperator(task_id="drop_expired_partitions", conn_id=POSTGRES, sql=DROP_EXPIRED)

    wait >> has_trades >> daily_stats >> analyze
    create_partitions >> has_trades
    create_partitions >> drop_expired


trades_postgres()
