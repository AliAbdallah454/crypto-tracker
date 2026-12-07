"""Write closed candles from the `candles.1m` topic to Parquet files, next to the backfill.

    uv run python -m crypto_tracker.processing.candle_writer
    uv run python -m crypto_tracker.processing.candle_writer --compact 2026-12-04   # compact one day

Each copy of this script is one member of the "candle-writer" consumer group. It writes to
<lake>/candles_live/ (the lake is `data/` locally, or S3 when $LAKE_ROOT says so); see
crypto_tracker.processing.lake_writer for how batches, offsets and compaction work. Readers keep
the most recently written copy of each (symbol, open_time). Query live and backfilled candles
together with `uv run python -m crypto_tracker.lake`.
"""

import argparse
import os
from datetime import date

from crypto_tracker import storage
from crypto_tracker.processing.lake_writer import FLUSH_INTERVAL_S, LakeWriter, compact_day

DEFAULT_DIR = storage.lake_path("candles_live")
MAX_BATCH = 50_000  # flush early while catching up on a backlog
PRICE = "DECIMAL(38, 10)"
KEY = ORDER = "symbol, open_time"

# Same column names and types as the backfill, plus who built the candle and when it was written.
SELECT_CANDLES = f"""
    SELECT
        symbol,
        open_time,
        close_time,
        make_timestamp(open_time * 1000) AS ts,
        CAST(open AS {PRICE}) AS open,
        CAST(high AS {PRICE}) AS high,
        CAST(low AS {PRICE}) AS low,
        CAST(close AS {PRICE}) AS close,
        CAST(volume AS {PRICE}) AS volume,
        CAST(quote_volume AS {PRICE}) AS quote_volume,
        trades,
        built_by,
        make_timestamp(written_at * 1000) AS written_at
    FROM read_json('{{src}}', format = 'newline_delimited', columns = {{{{
        'symbol': 'VARCHAR', 'open_time': 'BIGINT', 'close_time': 'BIGINT',
        'open': 'VARCHAR', 'high': 'VARCHAR', 'low': 'VARCHAR', 'close': 'VARCHAR',
        'volume': 'VARCHAR', 'quote_volume': 'VARCHAR', 'trades': 'BIGINT',
        'built_by': 'VARCHAR', 'written_at': 'BIGINT'
    }}}})
    ORDER BY symbol, open_time
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--name", default=f"writer-{os.getpid()}")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--group", default="candle-writer")
    parser.add_argument("--topic", default="candles.1m")
    parser.add_argument("--data-dir", default=DEFAULT_DIR)
    parser.add_argument("--flush-interval", type=float, default=FLUSH_INTERVAL_S, help="seconds between writes")
    parser.add_argument("--compact", type=date.fromisoformat, metavar="DATE",
                        help="compact one finished UTC day (YYYY-MM-DD) and exit, instead of consuming")
    args = parser.parse_args()

    if args.compact:
        compact_day(args.data_dir, args.compact, key=KEY, order=ORDER)
        return
    LakeWriter(name=args.name, bootstrap=args.bootstrap, topic=args.topic, group=args.group, root=args.data_dir,
               select_sql=SELECT_CANDLES, time_field="open_time", flush_interval=args.flush_interval,
               max_batch=MAX_BATCH).run()


if __name__ == "__main__":
    main()
