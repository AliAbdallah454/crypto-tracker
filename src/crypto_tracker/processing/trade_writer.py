"""Write every trade from the `trades` topic to Parquet files in the lake (the bronze layer).

    uv run python -m crypto_tracker.processing.trade_writer
    uv run python -m crypto_tracker.processing.trade_writer --compact 2026-12-04   # compact one day

Each copy of this script is one member of the "trade-writer" consumer group. It writes to
<lake>/trades/date=YYYY-MM-DD/ (the lake is `data/` locally, or S3 when $LAKE_ROOT says so); see
crypto_tracker.processing.lake_writer for how batches, offsets and compaction work. A trade can
be written twice after a crash; compaction keeps one copy per (exchange, symbol, trade_id).

Query it with:
    duckdb -c "FROM read_parquet('data/trades/**/*.parquet', hive_partitioning = true) LIMIT 5"
"""

import argparse
import os
from datetime import date

from crypto_tracker import storage
from crypto_tracker.processing.lake_writer import FLUSH_INTERVAL_S, LakeWriter, compact_day

DEFAULT_DIR = storage.lake_path("trades")
MAX_BATCH = 200_000  # flush early while catching up on a backlog
PRICE = "DECIMAL(38, 10)"
KEY = "exchange, symbol, trade_id"
ORDER = "symbol, event_time, trade_id"

SELECT_TRADES = f"""
    SELECT
        exchange,
        symbol,
        trade_id,
        event_time,
        make_timestamp(event_time * 1000) AS ts,
        CAST(price AS {PRICE}) AS price,
        CAST(qty AS {PRICE}) AS qty,
        side,
        make_timestamp(ingest_time * 1000) AS ingest_time,
        make_timestamp(written_at * 1000) AS written_at
    FROM read_json('{{src}}', format = 'newline_delimited', columns = {{{{
        'exchange': 'VARCHAR', 'symbol': 'VARCHAR', 'trade_id': 'BIGINT', 'event_time': 'BIGINT',
        'price': 'VARCHAR', 'qty': 'VARCHAR', 'side': 'VARCHAR', 'ingest_time': 'BIGINT',
        'written_at': 'BIGINT'
    }}}})
    ORDER BY symbol, event_time, trade_id
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--name", default=f"trade-writer-{os.getpid()}")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--group", default="trade-writer")
    parser.add_argument("--topic", default="trades")
    parser.add_argument("--data-dir", default=DEFAULT_DIR)
    parser.add_argument("--flush-interval", type=float, default=FLUSH_INTERVAL_S, help="seconds between writes")
    parser.add_argument("--compact", type=date.fromisoformat, metavar="DATE",
                        help="compact one finished UTC day (YYYY-MM-DD) and exit, instead of consuming")
    args = parser.parse_args()

    if args.compact:
        compact_day(args.data_dir, args.compact, key=KEY, order=ORDER)
        return
    LakeWriter(name=args.name, bootstrap=args.bootstrap, topic=args.topic, group=args.group, root=args.data_dir,
               select_sql=SELECT_TRADES, time_field="event_time", flush_interval=args.flush_interval,
               max_batch=MAX_BATCH).run()


if __name__ == "__main__":
    main()
