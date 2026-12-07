"""Build 1-minute OHLCV candles from the `trades` topic and publish them to `candles.1m`.

Each copy of this script is one member of the "candle-builder" consumer group; Kafka
splits the trade partitions between however many copies are running. Usage:

    uv run python -m crypto_tracker.processing.candles --name consumer-1
    uv run python -m crypto_tracker.processing.candle_group        # launches 2 members at once

A candle for minute M of a symbol is closed and published when the first of these happens:
  1. a trade for a later minute of the same symbol arrives,
  2. the partition's newest trade time passes the end of M plus a grace period, or
  3. the partition has been quiet for the grace period and the wall clock is past it.

Offsets are committed by hand, only up to trades whose candles are already published.
After a crash, the next owner of a partition re-reads the unfinished minutes and rebuilds
them, so a candle can occasionally be published twice; consumers should upsert by
(symbol, open_time).
"""

import argparse
import json
import os
import signal
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal

from confluent_kafka import Consumer, KafkaError, Message, Producer, TopicPartition

MINUTE_MS = 60_000
GRACE_MS = 5_000  # how long to wait for stragglers after a minute ends
COMMIT_INTERVAL_S = 5


def fmt(d: Decimal) -> str:
    return format(d.normalize(), "f")


@dataclass
class Candle:
    symbol: str
    minute: int  # event_time // MINUTE_MS
    partition: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal = Decimal(0)  # in the coin, e.g. BTC
    quote_volume: Decimal = Decimal(0)  # in USDT
    trades: int = 0

    @property
    def end_ms(self) -> int:
        return (self.minute + 1) * MINUTE_MS

    def add(self, price: Decimal, qty: Decimal) -> None:
        self.high = max(self.high, price)
        self.low = min(self.low, price)
        self.close = price
        self.volume += qty
        self.quote_volume += price * qty
        self.trades += 1

    def to_dict(self, built_by: str) -> dict:
        return {
            "symbol": self.symbol,
            "interval": "1m",
            "open_time": self.minute * MINUTE_MS,
            "close_time": self.end_ms - 1,
            "open": fmt(self.open),
            "high": fmt(self.high),
            "low": fmt(self.low),
            "close": fmt(self.close),
            "volume": fmt(self.volume),
            "quote_volume": fmt(self.quote_volume),
            "trades": self.trades,
            "built_by": built_by,
        }


class CandleBuilder:
    def __init__(self, name: str, bootstrap: str, in_topic: str, out_topic: str, group: str) -> None:
        self.name = name
        self.in_topic = in_topic
        self.out_topic = out_topic
        self.running = True
        self.late = 0

        self.open: dict[str, Candle] = {}  # symbol -> candle being built
        self.last_closed: dict[str, int] = {}  # symbol -> last published minute
        # Per-partition bookkeeping, reset whenever partitions are (re)assigned.
        self.last_offset: dict[int, int] = {}  # last offset processed
        self.minute_start: dict[int, dict[int, int]] = {}  # minute -> first offset seen for it
        self.floor: dict[int, int] = {}  # oldest minute we may build after (re)assignment
        self.watermark: dict[int, int] = {}  # newest trade time seen
        self.last_seen: dict[int, float] = {}  # wall-clock time of the last message

        self.consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "client.id": name,
            "enable.auto.commit": False,  # we commit only after candles are published
            "auto.offset.reset": "earliest",  # a brand-new group starts from the oldest trade
        })
        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "client.id": f"{name}-producer",
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 10,
        })

    def log(self, text: str) -> None:
        print(f"[{self.name}] {text}", flush=True)

    # --- consuming -------------------------------------------------------------------

    def on_trade(self, partition: int, offset: int, trade: dict) -> None:
        self.last_offset[partition] = offset
        self.last_seen[partition] = time.monotonic()
        event_time = trade["event_time"]
        self.watermark[partition] = max(self.watermark.get(partition, 0), event_time)

        symbol, minute = trade["symbol"], event_time // MINUTE_MS
        self.floor.setdefault(partition, minute)
        self.minute_start.setdefault(partition, {}).setdefault(minute, offset)
        price, qty = Decimal(trade["price"]), Decimal(trade["qty"])

        candle = self.open.get(symbol)
        if candle is not None and minute > candle.minute:
            self.publish(candle)  # rule 1: a later minute started
            candle = None
        if (
            minute < self.floor[partition]
            or minute <= self.last_closed.get(symbol, -1)
            or (candle is not None and minute < candle.minute)
        ):
            self.late += 1
            return
        if candle is None:
            candle = self.open[symbol] = Candle(symbol, minute, partition, price, price, price, price)
        candle.add(price, qty)

    def close_expired(self) -> None:
        now_ms = int(time.time() * 1000)
        for candle in list(self.open.values()):
            deadline = candle.end_ms + GRACE_MS
            p = candle.partition
            caught_up = self.watermark[p] >= deadline  # rule 2
            idle = time.monotonic() - self.last_seen[p] >= GRACE_MS / 1000 and now_ms >= deadline  # rule 3
            if caught_up or idle:
                self.publish(candle)

    def publish(self, candle: Candle) -> None:
        del self.open[candle.symbol]
        self.last_closed[candle.symbol] = candle.minute
        self.producer.produce(
            self.out_topic,
            key=candle.symbol,
            value=json.dumps(candle.to_dict(self.name)),
            on_delivery=self.on_delivery,
        )
        start = datetime.fromtimestamp(candle.minute * 60, timezone.utc).strftime("%H:%M")
        self.log(
            f"p{candle.partition} {candle.symbol:<9} {start} UTC  O={fmt(candle.open)} H={fmt(candle.high)} "
            f"L={fmt(candle.low)} C={fmt(candle.close)}  vol={fmt(candle.volume)} trades={candle.trades}"
        )

    def on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self.log(f"failed to publish candle {msg.key()}: {err}")

    # --- offsets and rebalancing ---------------------------------------------------------

    def safe_offset(self, partition: int) -> int | None:
        """Where a new owner should resume so that every unpublished candle is rebuilt in full."""
        if partition not in self.last_offset:
            return None
        open_minutes = [c.minute for c in self.open.values() if c.partition == partition]
        if not open_minutes:
            return self.last_offset[partition] + 1
        # Resume from the first trade of the oldest unfinished minute. Trades in a partition
        # arrive in (roughly) time order, so everything before it belongs to published candles.
        oldest = min(open_minutes)
        starts = self.minute_start[partition]
        for m in [m for m in starts if m < oldest]:
            del starts[m]
        return min(starts.values())

    def commit(self, partitions: list[int]) -> None:
        self.producer.flush()  # candles must be safely in Kafka before we move the offsets
        offsets = [
            TopicPartition(self.in_topic, p, off)
            for p in partitions
            if (off := self.safe_offset(p)) is not None
        ]
        if offsets:
            self.consumer.commit(offsets=offsets, asynchronous=False)

    def on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        self.log(f"assigned partitions {sorted(tp.partition for tp in partitions)}")

    def on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        revoked = [tp.partition for tp in partitions]
        self.log(f"partitions {sorted(revoked)} revoked, committing and handing them over")
        self.commit(revoked)
        # The new owner rebuilds the open candles from the committed offsets.
        for candle in [c for c in self.open.values() if c.partition in revoked]:
            del self.open[candle.symbol]
        for state in (self.last_offset, self.minute_start, self.floor, self.watermark, self.last_seen):
            for p in revoked:
                state.pop(p, None)

    # --- main loop -----------------------------------------------------------------------

    def stop(self, *_) -> None:
        self.running = False

    def run(self) -> None:
        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)
        self.consumer.subscribe([self.in_topic], on_assign=self.on_assign, on_revoke=self.on_revoke)
        self.log(f"started (pid {os.getpid()}), waiting for partitions...")

        last_commit = time.monotonic()
        try:
            while self.running:
                msg = self.consumer.poll(0.5)
                if msg is not None:
                    if msg.error():
                        self.log(f"consumer error: {msg.error()}")
                    else:
                        self.on_trade(msg.partition(), msg.offset(), json.loads(msg.value()))
                self.close_expired()
                self.producer.poll(0)
                if time.monotonic() - last_commit >= COMMIT_INTERVAL_S:
                    self.commit([tp.partition for tp in self.consumer.assignment()])
                    last_commit = time.monotonic()
        finally:
            # Unfinished candles are not published; whoever gets these partitions next rebuilds them.
            self.commit([tp.partition for tp in self.consumer.assignment()])
            self.consumer.close()  # leaves the group right away, triggering a rebalance
            self.log(f"stopped ({self.late} late trades dropped)")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--name", default=f"consumer-{os.getpid()}")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--group", default="candle-builder")
    parser.add_argument("--in-topic", default="trades")
    parser.add_argument("--out-topic", default="candles.1m")
    args = parser.parse_args()

    CandleBuilder(args.name, args.bootstrap, args.in_topic, args.out_topic, args.group).run()


if __name__ == "__main__":
    main()
