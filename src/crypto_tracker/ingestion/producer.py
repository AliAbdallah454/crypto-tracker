"""Stream Binance trades and publish them to Kafka.

Start Kafka first with `docker compose up -d`. Usage:

    uv run python -m crypto_tracker.ingestion.producer                  # top 100 coins -> topic "trades"
    uv run python -m crypto_tracker.ingestion.producer --top 20         # top 20 instead
    uv run python -m crypto_tracker.ingestion.producer solusdt bnbusdt  # pick symbols
    uv run python -m crypto_tracker.ingestion.producer --bootstrap localhost:9092 --topic trades
"""

import argparse
import asyncio
import json
import os
import signal
import time

import websockets
from confluent_kafka import KafkaError, Message, Producer

from crypto_tracker.ingestion.binance_stream import DEFAULT_TOP, build_url, top_symbols


def normalize_trade(data: dict) -> dict:
    """Turn Binance's one-letter fields into our own exchange-independent schema."""
    return {
        "exchange": "binance",
        "symbol": data["s"],
        "trade_id": data["t"],
        "price": data["p"],  # kept as strings so no precision is lost
        "qty": data["q"],
        "side": "sell" if data["m"] else "buy",  # m = buyer is the market maker
        "event_time": data["T"],  # when the trade happened (ms since epoch)
        "ingest_time": int(time.time() * 1000),  # when we received it
    }


class Stats:
    def __init__(self) -> None:
        self.sent = 0
        self.failed = 0

    def on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self.failed += 1
            print(f"Delivery failed for {msg.key()}: {err}")
        else:
            self.sent += 1


def make_producer(bootstrap: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap,
        "client.id": "binance-trades-producer",
        # Reliability: retries can't create duplicates, and every write is fully acknowledged.
        "enable.idempotence": True,
        "acks": "all",
        # Throughput: wait up to 10 ms to batch messages together, then compress the batch.
        "linger.ms": 10,
        "compression.type": "zstd",
    })


async def run(symbols: list[str], bootstrap: str, topic: str) -> None:
    # Treat SIGTERM (docker stop, kill) like Ctrl+C so the finally block still flushes.
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)

    producer = make_producer(bootstrap)
    stats = Stats()
    url = build_url(symbols, "trade")
    print(f"Streaming {len(symbols)} symbols from Binance to Kafka topic '{topic}' at {bootstrap}")

    last_report = time.monotonic()
    try:
        # websockets reconnects automatically when iterating over connect().
        async for ws in websockets.connect(url, ping_interval=20):
            try:
                async for message in ws:
                    trade = normalize_trade(json.loads(message)["data"])
                    try:
                        # Keyed by symbol so each coin's trades land in one partition, in order.
                        producer.produce(
                            topic,
                            key=trade["symbol"],
                            value=json.dumps(trade),
                            on_delivery=stats.on_delivery,
                        )
                    except BufferError:
                        # Local queue is full (Kafka down or slow): wait for it to drain, then retry once.
                        producer.poll(1)
                        producer.produce(topic, key=trade["symbol"], value=json.dumps(trade), on_delivery=stats.on_delivery)
                    producer.poll(0)  # serve delivery callbacks without blocking

                    if time.monotonic() - last_report >= 10:
                        print(f"sent={stats.sent} failed={stats.failed} queued={len(producer)}")
                        last_report = time.monotonic()
            except websockets.ConnectionClosed:
                print("Binance connection closed, reconnecting...")
    finally:
        print("Flushing pending messages...")
        remaining = producer.flush(10)
        print(f"Done. sent={stats.sent} failed={stats.failed} unsent={remaining}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("symbols", nargs="*", help="symbols to stream (default: the current top coins)")
    parser.add_argument("--top", type=int, default=DEFAULT_TOP, help="how many top coins when no symbols are given")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--topic", default="trades")
    args = parser.parse_args()

    try:
        asyncio.run(run(args.symbols or top_symbols(args.top), args.bootstrap, args.topic))
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass


if __name__ == "__main__":
    main()
