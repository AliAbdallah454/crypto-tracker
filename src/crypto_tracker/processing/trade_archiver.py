"""Archive every trade from the `trades` topic into PostgreSQL (the table in sql/trades.sql).

    uv run python -m crypto_tracker.processing.trade_archiver
    uv run python -m crypto_tracker.processing.trade_archiver --dsn postgresql://user@localhost:5432/crypto

The connection string comes from --dsn, else $DATABASE_URL, else ali@localhost:5432/postgres.
Keep the password out of it: put it in $PGPASSWORD or ~/.pgpass, which the driver reads itself.
Both variables are also read from a .env file in the project folder (real environment
variables win over it):

    DATABASE_URL=postgresql://ali@localhost:5432/postgres
    PGPASSWORD=...

Each copy of this script is one member of the "trade-archiver" consumer group. It buffers trades
and, every few seconds, inserts them in one transaction and only then commits the offsets. After
a crash the uncommitted trades are read and inserted again; the primary key skips the ones that
are already there, so every trade ends up in the table exactly once.

If the database goes away, the archiver pauses the topic, keeps its batch and retries with a
growing delay. Kafka holds the trades meanwhile, so nothing is lost as long as the database is
back before the topic's retention (7 days) runs out.
"""

import argparse
import json
import os
import signal
import time
from datetime import UTC, date, datetime, timedelta

import psycopg
from confluent_kafka import Consumer, TopicPartition
from dotenv import load_dotenv

DEFAULT_DSN = "postgresql://ali@localhost:5432/postgres"
FLUSH_INTERVAL_S = 5
MAX_BATCH = 20_000  # flush early while catching up on a backlog
MAX_RETRY_DELAY_S = 60

# Trades are copied into this per-connection scratch table (COPY is the fastest way into
# Postgres), then moved into `trades` with one INSERT that converts the types and skips duplicates.
CREATE_STAGING = """
    CREATE TEMP TABLE IF NOT EXISTS trades_staging (
        exchange text, symbol text, trade_id bigint, price text, qty text, side text,
        event_time bigint, ingest_time bigint
    ) ON COMMIT DELETE ROWS
"""
COPY_STAGING = "COPY trades_staging (exchange, symbol, trade_id, price, qty, side, event_time, ingest_time) FROM STDIN"
MOVE_STAGING = """
    INSERT INTO trades (symbol, event_time, trade_id, exchange, price, qty, side, ingest_time)
    SELECT symbol, to_timestamp(event_time / 1000.0), trade_id, exchange,
           price::numeric, qty::numeric, side, to_timestamp(ingest_time / 1000.0)
    FROM trades_staging
    ON CONFLICT DO NOTHING
"""
FIELDS = ("exchange", "symbol", "trade_id", "price", "qty", "side", "event_time", "ingest_time")


def trade_date(event_time_ms: int) -> date:
    return datetime.fromtimestamp(event_time_ms / 1000, UTC).date()


def partition_sql(day: date) -> str:
    """The partition of `trades` that holds one UTC day, e.g. trades_20261205."""
    return (
        f"CREATE TABLE IF NOT EXISTS trades_{day:%Y%m%d} PARTITION OF trades "
        f"FOR VALUES FROM ('{day} 00:00+00') TO ('{day + timedelta(days=1)} 00:00+00')"
    )


class TradeArchiver:
    def __init__(self, name: str, bootstrap: str, topic: str, group: str, dsn: str, flush_interval: float) -> None:
        self.name = name
        self.topic = topic
        self.dsn = dsn
        self.flush_interval = flush_interval
        self.running = True

        self.db: psycopg.Connection | None = None
        self.partitions: set[date] = set()  # days whose partition exists (as far as we know)
        self.batch: list[dict] = []
        self.offsets: dict[int, int] = {}  # partition -> next offset to commit once the batch is in the database
        self.last_flush = time.monotonic()
        self.inserted = 0
        self.duplicates = 0

        self.paused = False  # True while the database is unreachable
        self.retry_delay = 1.0
        self.retry_at = 0.0

        self.consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "client.id": name,
            "enable.auto.commit": False,  # we commit only after the trades are in the database
            "auto.offset.reset": "earliest",  # a brand-new group archives everything still in Kafka
        })

    def log(self, text: str) -> None:
        print(f"[{self.name}] {text}", flush=True)

    def connect(self) -> psycopg.Connection:
        if self.db is None or self.db.closed:
            self.db = psycopg.connect(self.dsn, application_name=self.name, connect_timeout=10)
            self.db.execute("SET TIME ZONE 'UTC'")
            self.db.execute(CREATE_STAGING)
            self.db.commit()
            self.partitions.clear()
            self.log("connected to the database")
        return self.db

    def insert(self, trades: list[dict]) -> int:
        """Insert trades in one transaction. Returns how many were new."""
        db = self.connect()
        with db.transaction():
            for day in sorted({trade_date(t["event_time"]) for t in trades} - self.partitions):
                db.execute(partition_sql(day))
            with db.cursor() as cur:
                with cur.copy(COPY_STAGING) as copy:
                    for t in trades:
                        copy.write_row([t[f] for f in FIELDS])
                cur.execute(MOVE_STAGING)
                inserted = cur.rowcount
        # Only after the commit: a rolled-back CREATE TABLE leaves no partition behind.
        self.partitions.update(trade_date(t["event_time"]) for t in trades)
        return inserted

    def flush(self) -> bool:
        """Insert the batch, then commit its offsets. Returns False if the database failed."""
        if self.batch:
            try:
                inserted = self.insert(self.batch)
            except psycopg.Error as e:
                self.log(f"database error, keeping {len(self.batch)} trades for later: {str(e).splitlines()[0]}")
                if self.db is not None:
                    self.db.close()  # start from a fresh connection next time
                return False
            self.inserted += inserted
            self.duplicates += len(self.batch) - inserted
            self.log(f"inserted {inserted} trades ({len(self.batch) - inserted} already there), {self.inserted} since start")
        if self.offsets:
            self.consumer.commit(
                offsets=[TopicPartition(self.topic, p, off) for p, off in self.offsets.items()],
                asynchronous=False,
            )
        self.batch.clear()
        self.offsets.clear()
        self.last_flush = time.monotonic()
        return True

    def try_flush(self) -> None:
        """Flush; while the database is down, stop reading new trades and retry with a growing delay."""
        if self.flush():
            if self.paused:
                self.consumer.resume(self.consumer.assignment())
                self.paused = False
                self.log("database is back, reading trades again")
            self.retry_delay = 1.0
            return
        if not self.paused:
            # Paused, poll() still keeps us in the group but returns no new trades.
            self.consumer.pause(self.consumer.assignment())
            self.paused = True
        self.log(f"retrying in {self.retry_delay:.0f}s")
        self.retry_at = time.monotonic() + self.retry_delay
        self.retry_delay = min(self.retry_delay * 2, MAX_RETRY_DELAY_S)

    def on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        self.log(f"assigned partitions {sorted(tp.partition for tp in partitions)}")
        if self.paused:
            consumer.pause(partitions)

    def on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        self.log(f"partitions {sorted(tp.partition for tp in partitions)} revoked, flushing first")
        if not self.flush():
            # Their offsets aren't committed, so the next owner reads these trades again.
            self.batch.clear()
            self.offsets.clear()

    def stop(self, *_) -> None:
        self.running = False

    def run(self) -> None:
        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)
        self.consumer.subscribe([self.topic], on_assign=self.on_assign, on_revoke=self.on_revoke)
        self.log(f"started (pid {os.getpid()}), reading '{self.topic}'")
        try:
            while self.running:
                msg = self.consumer.poll(0.5)
                if msg is not None:
                    if msg.error():
                        self.log(f"consumer error: {msg.error()}")
                    else:
                        self.batch.append(json.loads(msg.value()))
                        self.offsets[msg.partition()] = msg.offset() + 1
                if self.paused:
                    if time.monotonic() >= self.retry_at:
                        self.try_flush()
                elif len(self.batch) >= MAX_BATCH or time.monotonic() - self.last_flush >= self.flush_interval:
                    self.try_flush()
        finally:
            if not self.flush():
                self.log(f"could not save {len(self.batch)} trades; they will be read again on the next start")
            self.consumer.close()
            if self.db is not None:
                self.db.close()
            self.log(f"stopped ({self.inserted} trades inserted, {self.duplicates} duplicates skipped)")


def main() -> None:
    load_dotenv()  # DATABASE_URL and PGPASSWORD from .env, unless already set
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--name", default=f"archiver-{os.getpid()}")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--group", default="trade-archiver")
    parser.add_argument("--topic", default="trades")
    parser.add_argument("--dsn", default=os.environ.get("DATABASE_URL", DEFAULT_DSN))
    parser.add_argument("--flush-interval", type=float, default=FLUSH_INTERVAL_S, help="seconds between inserts")
    args = parser.parse_args()

    TradeArchiver(args.name, args.bootstrap, args.topic, args.group, args.dsn, args.flush_interval).run()


if __name__ == "__main__":
    main()
