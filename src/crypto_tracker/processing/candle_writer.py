"""Write closed candles from the `candles.1m` topic to Parquet files, next to the backfill.

    uv run python -m crypto_tracker.processing.candle_writer
    uv run python -m crypto_tracker.processing.candle_writer --compact 2026-12-04   # compact one day

Each copy of this script is one member of the "candle-writer" consumer group. It buffers
candles and, every minute, writes them to Parquet and only then commits the offsets. After a
crash the unwritten candles are simply read and written again, so a candle can end up on disk
twice; readers keep the most recently written copy of each (symbol, open_time).

Layout, hive-partitioned by the candle's UTC date:
    data/candles_live/date=2026-12-03/part-<uuid>.parquet    today: one small file per flush
    data/candles_live/date=2026-12-02/candles.parquet        past days: compacted into one file

Compacting a past day merges its part files, deduplicates them and replaces them with a single
candles.parquet. The writer doesn't do this itself: the Airflow DAG `candles_daily` runs
`--compact` for each finished day (see airflow/). Query live and backfilled candles together with
`uv run python -m crypto_tracker.lake`.
"""

import argparse
import json
import os
import signal
import tempfile
import time
import uuid
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
from confluent_kafka import Consumer, TopicPartition

DEFAULT_DIR = Path("data/candles_live")
FLUSH_INTERVAL_S = 60
MAX_BATCH = 50_000  # flush early while catching up on a backlog
PRICE = "DECIMAL(38, 10)"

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


def candle_date(open_time_ms: int) -> date:
    return datetime.fromtimestamp(open_time_ms / 1000, UTC).date()


def write_part(folder: Path, rows: list[dict]) -> None:
    """Write one batch of candles to a new part file in `folder`."""
    folder.mkdir(parents=True, exist_ok=True)
    dest = folder / f"part-{uuid.uuid4().hex}.parquet"
    tmp = dest.with_name(dest.name + ".tmp")
    with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as f:
        f.writelines(json.dumps(r) + "\n" for r in rows)
    try:
        with duckdb.connect() as con:
            con.execute(f"COPY ({SELECT_CANDLES.format(src=f.name)}) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)")
    finally:
        os.unlink(f.name)
    tmp.replace(dest)  # atomic: DuckDB never sees a half-written file


def compact(folder: Path) -> int:
    """Merge a day's files into one deduplicated candles.parquet. Returns the number of candles."""
    files = sorted(folder.glob("*.parquet"))
    dest = folder / "candles.parquet"
    tmp = folder / f"candles.parquet.{uuid.uuid4().hex}.tmp"
    file_list = ", ".join(f"'{f}'" for f in files)
    with duckdb.connect() as con:
        con.execute(f"""
            COPY (
                SELECT * FROM read_parquet([{file_list}])
                QUALIFY row_number() OVER (PARTITION BY symbol, open_time ORDER BY written_at DESC) = 1
                ORDER BY symbol, open_time
            ) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)
        """)
        rows = con.execute(f"SELECT count(*) FROM read_parquet('{tmp}')").fetchone()[0]
    tmp.replace(dest)
    # If we crash before this, the next compaction simply merges the leftovers again.
    for f in files:
        if f != dest:
            f.unlink(missing_ok=True)
    return rows


def compact_day(root: Path, day: date) -> None:
    """Compact one finished day. Safe to re-run: an already compacted day is left as it is."""
    if day >= datetime.now(UTC).date():
        raise SystemExit(f"{day} isn't finished yet (UTC); only past days can be compacted")
    folder = root / f"date={day}"
    if not any(folder.glob("part-*.parquet")):
        print(f"{folder}: nothing to compact")
        return
    rows = compact(folder)
    print(f"{folder}: compacted into candles.parquet ({rows} candles)")


class CandleWriter:
    def __init__(self, name: str, bootstrap: str, topic: str, group: str, root: Path, flush_interval: float) -> None:
        self.name = name
        self.topic = topic
        self.root = root
        self.flush_interval = flush_interval
        self.running = True

        self.batch: list[dict] = []
        self.offsets: dict[int, int] = {}  # partition -> next offset to commit once the batch is on disk
        self.last_flush = time.monotonic()
        self.written = 0

        self.consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "client.id": name,
            "enable.auto.commit": False,  # we commit only after candles are on disk
            "auto.offset.reset": "earliest",  # a brand-new group writes everything still in Kafka
        })

    def log(self, text: str) -> None:
        print(f"[{self.name}] {text}", flush=True)

    def flush(self) -> None:
        if self.batch:
            written_at = int(time.time() * 1000)
            by_date: dict[date, list[dict]] = {}
            for candle in self.batch:
                candle["written_at"] = written_at
                by_date.setdefault(candle_date(candle["open_time"]), []).append(candle)
            for day, rows in sorted(by_date.items()):
                write_part(self.root / f"date={day}", rows)
            self.written += len(self.batch)
            days = ", ".join(str(d) for d in sorted(by_date))
            self.log(f"wrote {len(self.batch)} candles ({days}), {self.written} since start")
        if self.offsets:
            self.consumer.commit(
                offsets=[TopicPartition(self.topic, p, off) for p, off in self.offsets.items()],
                asynchronous=False,
            )
        self.batch.clear()
        self.offsets.clear()
        self.last_flush = time.monotonic()

    def on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        self.log(f"assigned partitions {sorted(tp.partition for tp in partitions)}")

    def on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        self.log(f"partitions {sorted(tp.partition for tp in partitions)} revoked, flushing first")
        self.flush()

    def stop(self, *_) -> None:
        self.running = False

    def run(self) -> None:
        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)
        self.consumer.subscribe([self.topic], on_assign=self.on_assign, on_revoke=self.on_revoke)
        self.log(f"started (pid {os.getpid()}), writing to {self.root}/")
        try:
            while self.running:
                msg = self.consumer.poll(0.5)
                if msg is not None:
                    if msg.error():
                        self.log(f"consumer error: {msg.error()}")
                    else:
                        self.batch.append(json.loads(msg.value()))
                        self.offsets[msg.partition()] = msg.offset() + 1
                if len(self.batch) >= MAX_BATCH or time.monotonic() - self.last_flush >= self.flush_interval:
                    self.flush()
        finally:
            self.flush()
            self.consumer.close()
            self.log(f"stopped ({self.written} candles written)")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--name", default=f"writer-{os.getpid()}")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--group", default="candle-writer")
    parser.add_argument("--topic", default="candles.1m")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DIR)
    parser.add_argument("--flush-interval", type=float, default=FLUSH_INTERVAL_S, help="seconds between writes")
    parser.add_argument("--compact", type=date.fromisoformat, metavar="DATE",
                        help="compact one finished UTC day (YYYY-MM-DD) and exit, instead of consuming")
    args = parser.parse_args()

    if args.compact:
        compact_day(args.data_dir, args.compact)
        return
    CandleWriter(args.name, args.bootstrap, args.topic, args.group, args.data_dir, args.flush_interval).run()


if __name__ == "__main__":
    main()
