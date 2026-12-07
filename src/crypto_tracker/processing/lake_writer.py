"""Write records from a Kafka topic to Parquet files in the lake, one folder per UTC day.

Shared by the candle writer (`candles.1m` -> candles_live/) and the trade writer
(`trades` -> trades/). Each running copy is one member of the writer's consumer group. It
buffers records and, every minute, writes them to Parquet and only then commits the offsets.
After a crash the unwritten records are simply read and written again, so a record can end up
in the lake twice; readers (and compaction) keep the most recently written copy.

Layout, hive-partitioned by the record's UTC date:
    <dataset>/date=2026-12-03/part-<uuid>.parquet    today: one small file per flush
    <dataset>/date=2026-12-02/data.parquet           past days: compacted into one file

Compacting a past day merges its part files, deduplicates them and replaces them with a single
data.parquet. The writers don't do this themselves: the Airflow DAG `daily_compaction` runs
`--compact` for each finished day.
"""

import json
import os
import signal
import tempfile
import time
import uuid
from datetime import UTC, date, datetime

from confluent_kafka import Consumer, TopicPartition

from crypto_tracker import storage

FLUSH_INTERVAL_S = 60
COMPACTED = "data.parquet"


def utc_date(ms: int) -> date:
    return datetime.fromtimestamp(ms / 1000, UTC).date()


def write_part(folder: str, rows: list[dict], select_sql: str) -> None:
    """Write one batch to a new part file in `folder`. `select_sql` reads the JSON lines in {src}."""
    with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as f:
        f.writelines(json.dumps(r) + "\n" for r in rows)
    try:
        with storage.connect() as con:
            storage.copy_to(con, select_sql.format(src=f.name), f"{folder}/part-{uuid.uuid4().hex}.parquet")
    finally:
        os.unlink(f.name)


def compact_day(root: str, day: date, key: str, order: str) -> None:
    """Merge a finished day's files into one deduplicated data.parquet. Safe to re-run.

    `key` is the columns that identify a record (the newest written copy wins), `order` how
    the merged file is sorted.
    """
    if day >= datetime.now(UTC).date():
        raise SystemExit(f"{day} isn't finished yet (UTC); only past days can be compacted")
    folder = f"{root}/date={day}"
    with storage.connect() as con:
        files = storage.glob(con, f"{folder}/*.parquet")
        if not any(f.rsplit("/", 1)[-1].startswith("part-") for f in files):
            print(f"{folder}: nothing to compact")
            return
        file_list = ", ".join(f"'{f}'" for f in files)
        rows = storage.copy_to(con, f"""
            SELECT * FROM read_parquet([{file_list}])
            QUALIFY row_number() OVER (PARTITION BY {key} ORDER BY written_at DESC) = 1
            ORDER BY {order}
        """, f"{folder}/{COMPACTED}")
    # If we crash before this, the next compaction simply merges the leftovers again.
    storage.delete([f for f in files if not f.endswith(f"/{COMPACTED}")])
    print(f"{folder}: compacted {len(files)} files into {COMPACTED} ({rows} rows)")


class LakeWriter:
    def __init__(self, *, name: str, bootstrap: str, topic: str, group: str, root: str, select_sql: str,
                 time_field: str, flush_interval: float, max_batch: int) -> None:
        self.name = name
        self.topic = topic
        self.root = root
        self.select_sql = select_sql
        self.time_field = time_field  # milliseconds since epoch; picks the date= folder
        self.flush_interval = flush_interval
        self.max_batch = max_batch
        self.running = True

        self.batch: list[dict] = []
        self.offsets: dict[int, int] = {}  # partition -> next offset to commit once the batch is written
        self.last_flush = time.monotonic()
        self.written = 0

        self.consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "client.id": name,
            "enable.auto.commit": False,  # we commit only after the records are written
            "auto.offset.reset": "earliest",  # a brand-new group writes everything still in Kafka
        })

    def log(self, text: str) -> None:
        print(f"[{self.name}] {text}", flush=True)

    def flush(self) -> None:
        if self.batch:
            written_at = int(time.time() * 1000)
            by_date: dict[date, list[dict]] = {}
            for record in self.batch:
                record["written_at"] = written_at
                by_date.setdefault(utc_date(record[self.time_field]), []).append(record)
            for day, rows in sorted(by_date.items()):
                write_part(f"{self.root}/date={day}", rows, self.select_sql)
            self.written += len(self.batch)
            days = ", ".join(str(d) for d in sorted(by_date))
            self.log(f"wrote {len(self.batch)} records ({days}), {self.written} since start")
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
        # ECS stops a task with SIGTERM, then waits stopTimeout before killing it: enough to flush.
        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)
        self.consumer.subscribe([self.topic], on_assign=self.on_assign, on_revoke=self.on_revoke)
        self.log(f"started (pid {os.getpid()}), writing '{self.topic}' to {self.root}/")
        try:
            while self.running:
                msg = self.consumer.poll(0.5)
                if msg is not None:
                    if msg.error():
                        self.log(f"consumer error: {msg.error()}")
                    else:
                        self.batch.append(json.loads(msg.value()))
                        self.offsets[msg.partition()] = msg.offset() + 1
                if len(self.batch) >= self.max_batch or time.monotonic() - self.last_flush >= self.flush_interval:
                    self.flush()
        finally:
            self.flush()
            self.consumer.close()
            self.log(f"stopped ({self.written} records written)")
