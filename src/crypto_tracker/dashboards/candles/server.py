"""Live candle dashboard: reads Kafka and serves a web UI at http://localhost:8000.

    uv run python -m crypto_tracker.dashboards.candles

Two background Kafka readers feed the page over a WebSocket:
  - `candles.1m` from the beginning: the finished candles built by the candle-builder group.
  - `trades` from the newest offset: live prices and the still-forming candle of the current minute.

The dashboard reads partitions directly (assign, not subscribe) and never commits, so it is
not a member of any consumer group and doesn't affect the candle-builder offsets.
"""

import asyncio
import json
import threading
import uuid
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path

import uvicorn
from confluent_kafka import OFFSET_BEGINNING, OFFSET_END, Consumer, TopicPartition
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

from crypto_tracker.ingestion.binance_stream import top_symbols

BOOTSTRAP = "localhost:9092"
MAX_CANDLES = 720  # per symbol: 12 hours of 1m candles
SNAPSHOT_CANDLES = 60  # per symbol in the initial snapshot; the selected coin's full history is fetched separately
TICK_INTERVAL_S = 0.25  # how often live prices are pushed to the browser
PAGE = Path(__file__).parent / "static" / "index.html"


class State:
    """Shared between the Kafka threads and the web server; guarded by `lock`."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.candles: dict[str, dict[int, dict]] = {}  # symbol -> open_time -> candle
        self.live: dict[str, dict] = {}  # symbol -> last price + forming candle
        self.changed: set[str] = set()  # symbols with live updates not yet pushed
        self.last_trade_id: dict[str, int] = {}
        self.ranking: list[str] = []  # symbols by 24h volume, for ordering the list in the UI
        self.stop = threading.Event()

    def add_candle(self, candle: dict) -> None:
        with self.lock:
            series = self.candles.setdefault(candle["symbol"], {})
            # Keyed by open_time, so a candle that was published twice simply replaces itself.
            series[candle["open_time"]] = candle
            while len(series) > MAX_CANDLES:
                del series[min(series)]

    def add_trade(self, trade: dict) -> None:
        symbol, price = trade["symbol"], trade["price"]
        with self.lock:
            # Skip duplicates (e.g. two producers running): trade ids only go up per symbol.
            if trade["trade_id"] <= self.last_trade_id.get(symbol, -1):
                return
            self.last_trade_id[symbol] = trade["trade_id"]

            minute_start = trade["event_time"] // 60_000 * 60_000
            live = self.live.get(symbol)
            forming = live and live["forming"]
            if not forming or forming["open_time"] != minute_start:
                forming = {"open_time": minute_start, "open": price, "high": price, "low": price,
                           "close": price, "volume": "0", "trades": 0}
            else:
                forming = dict(forming)  # copy, so a snapshot being serialized never changes underneath
            if Decimal(price) > Decimal(forming["high"]):
                forming["high"] = price
            if Decimal(price) < Decimal(forming["low"]):
                forming["low"] = price
            forming["close"] = price
            forming["volume"] = str(Decimal(forming["volume"]) + Decimal(trade["qty"]))
            forming["trades"] += 1
            self.live[symbol] = {"price": price, "side": trade["side"], "time": trade["event_time"], "forming": forming}
            self.changed.add(symbol)

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "type": "snapshot",
                "symbols": self.ranking,
                "candles": {s: [c[t] for t in sorted(c)[-SNAPSHOT_CANDLES:]] for s, c in self.candles.items()},
                "live": dict(self.live),
            }

    def history(self, symbol: str) -> list[dict]:
        with self.lock:
            series = self.candles.get(symbol, {})
            return [series[t] for t in sorted(series)]

    def take_changes(self) -> dict:
        with self.lock:
            changes = {s: self.live[s] for s in self.changed}
            self.changed.clear()
            return changes


def read_topic(state: State, topic: str, start: int, on_message) -> None:
    """Read every partition of `topic` from `start` until stopped (runs in a thread)."""
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"dashboard-{uuid.uuid4()}",  # required by the client, but never used to commit
        "enable.auto.commit": False,
    })
    partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
    consumer.assign([TopicPartition(topic, p, start) for p in partitions])
    try:
        while not state.stop.is_set():
            msg = consumer.poll(0.5)
            if msg is None or msg.error():
                continue
            on_message(json.loads(msg.value()))
    finally:
        consumer.close()


state = State()
clients: set[WebSocket] = set()


async def broadcast(message: dict) -> None:
    text = json.dumps(message)
    for ws in list(clients):
        try:
            await ws.send_text(text)
        except Exception:
            clients.discard(ws)


async def push_updates(candle_queue: asyncio.Queue) -> None:
    while True:
        await asyncio.sleep(TICK_INTERVAL_S)
        candles = []
        while not candle_queue.empty():
            candles.append(candle_queue.get_nowait())
        if candles:
            await broadcast({"type": "candles", "candles": candles})
        if changes := state.take_changes():
            await broadcast({"type": "live", "live": changes})


@asynccontextmanager
async def lifespan(app: FastAPI):
    loop = asyncio.get_running_loop()
    candle_queue: asyncio.Queue = asyncio.Queue()

    def on_candle(candle: dict) -> None:
        state.add_candle(candle)
        loop.call_soon_threadsafe(candle_queue.put_nowait, candle)

    threads = [
        threading.Thread(target=read_topic, args=(state, "candles.1m", OFFSET_BEGINNING, on_candle), daemon=True),
        threading.Thread(target=read_topic, args=(state, "trades", OFFSET_END, state.add_trade), daemon=True),
    ]
    for t in threads:
        t.start()
    try:
        ranked = await asyncio.to_thread(top_symbols, 200)
        state.ranking = [s.upper() for s in ranked]
    except Exception as e:
        print(f"Could not load the volume ranking ({e}); the list will be alphabetical")
    pusher = asyncio.create_task(push_updates(candle_queue))
    yield
    pusher.cancel()
    state.stop.set()
    for t in threads:
        t.join(timeout=2)


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(PAGE)


@app.get("/api/candles/{symbol}")
async def candles(symbol: str) -> list[dict]:
    return state.history(symbol.upper())


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    await ws.accept()
    await ws.send_text(json.dumps(state.snapshot()))
    clients.add(ws)
    try:
        while True:
            await ws.receive_text()  # we don't expect messages; this just waits for disconnect
    except WebSocketDisconnect:
        clients.discard(ws)


def main() -> None:
    print("Dashboard on http://localhost:8000")
    uvicorn.run(app, host="127.0.0.1", port=8000, log_level="warning")


if __name__ == "__main__":
    main()
