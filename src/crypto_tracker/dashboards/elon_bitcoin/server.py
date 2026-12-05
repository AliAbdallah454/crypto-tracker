"""Elon × Bitcoin: the BTC price 5 days before and after each Elon Musk post that mentions Bitcoin.

    uv run python -m crypto_tracker.dashboards.elon_bitcoin      # http://localhost:8001

Run it from the project folder. It reads the data lake through the DuckDB views in
crypto_tracker.lake (elon_posts and candles), so posts and candles added later, by the
backfills or the live writers, show up without changing anything here.
"""

import threading
import time
from pathlib import Path

import duckdb
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse

from crypto_tracker.lake import connect

SYMBOL = "BTCUSDT"
WINDOW_DAYS = 5
# Same rule as the notebook: the name, the ticker (with or without $), the ₿ sign, its creator.
BITCOIN = r"\bbitcoins?\b|\$?\bbtc\b|₿|\bsatoshi"
INTERVALS = {"15m": 15, "1h": 60, "4h": 240}  # candle sizes the chart can show, in minutes
CACHE_S = 300  # how long the list of mentions is reused before it is recomputed
PAGE = Path(__file__).parent / "static" / "index.html"

# Every mention with the BTC price at fixed offsets from it. A price only counts if a candle
# exists within an hour of the offset, so posts before the BTC history (2017) or too recent to
# have a 5-day-later price get NULL instead of a wrong number.
MENTIONS_SQL = f"""
    WITH mentions AS (
        SELECT * FROM elon_posts WHERE regexp_matches(text, $pattern, 'i')
    ),
    btc AS MATERIALIZED (
        SELECT ts, CAST(close AS DOUBLE) AS close FROM candles WHERE symbol = '{SYMBOL}'
    ),
    points AS (
        SELECT m.id, o.name, m.created_at + to_minutes(o.minutes) AS t
        FROM mentions m, (VALUES
            ('before_5d', -{WINDOW_DAYS * 1440}), ('at_post', 0), ('after_1h', 60),
            ('after_1d', 1440), ('after_5d', {WINDOW_DAYS * 1440})
        ) o(name, minutes)
    ),
    prices AS (
        SELECT p.id, p.name, CASE WHEN b.ts > p.t - INTERVAL 1 HOUR THEN b.close END AS price
        FROM points p ASOF LEFT JOIN btc b ON p.t >= b.ts
    )
    SELECT
        m.id::VARCHAR AS id,  -- as text: 19-digit ids don't fit in a JavaScript number
        epoch(m.created_at)::BIGINT AS time,
        m.text, m.url, m.likes, m.views, m.is_reply, m.in_reply_to_author, m.quoted_author, m.quoted_text,
        max(price) FILTER (WHERE name = 'before_5d') AS before_5d,
        max(price) FILTER (WHERE name = 'at_post') AS at_post,
        max(price) FILTER (WHERE name = 'after_1h') AS after_1h,
        max(price) FILTER (WHERE name = 'after_1d') AS after_1d,
        max(price) FILTER (WHERE name = 'after_5d') AS after_5d
    FROM mentions m LEFT JOIN prices USING (id)
    GROUP BY ALL
    ORDER BY time DESC
"""

WINDOW_SQL = f"""
    SELECT
        epoch(time_bucket(to_minutes($minutes), ts))::BIGINT AS time,
        CAST(arg_min(open, ts) AS DOUBLE) AS open,
        CAST(max(high) AS DOUBLE) AS high,
        CAST(min(low) AS DOUBLE) AS low,
        CAST(arg_max(close, ts) AS DOUBLE) AS close,
        CAST(sum(volume) AS DOUBLE) AS volume
    FROM candles
    WHERE symbol = '{SYMBOL}' AND ts >= to_timestamp($start)::TIMESTAMP AND ts < to_timestamp($end)::TIMESTAMP
    GROUP BY ALL
    ORDER BY time
"""


class Lake:
    """One in-memory DuckDB with the lake views; each request gets its own cursor."""

    def __init__(self) -> None:
        self.con = connect()
        self.lock = threading.Lock()
        self.mentions: list[dict] = []
        self.loaded_at = 0.0

    def query(self, sql: str, params: dict) -> list[dict]:
        cur = self.con.cursor()
        try:
            rel = cur.execute(sql, params)
            columns = [d[0] for d in rel.description]
            return [dict(zip(columns, row)) for row in rel.fetchall()]
        finally:
            cur.close()

    def get_mentions(self) -> list[dict]:
        with self.lock:
            if time.monotonic() - self.loaded_at > CACHE_S:
                self.mentions = self.query(MENTIONS_SQL, {"pattern": BITCOIN})
                self.loaded_at = time.monotonic()
            return self.mentions


app = FastAPI()
lake: Lake | None = None


def get_lake() -> Lake:
    global lake
    if lake is None:
        try:
            lake = Lake()
        except duckdb.Error as e:
            raise HTTPException(503, f"Data lake not ready: {str(e).splitlines()[0]}") from e
    return lake


@app.get("/")
def index() -> FileResponse:
    return FileResponse(PAGE)


@app.get("/api/mentions")
def mentions() -> dict:
    return {"symbol": SYMBOL, "window_days": WINDOW_DAYS, "mentions": get_lake().get_mentions()}


@app.get("/api/window/{post_id}")
def window(post_id: str, interval: str = "1h") -> dict:
    if interval not in INTERVALS:
        raise HTTPException(400, f"interval must be one of {', '.join(INTERVALS)}")
    lk = get_lake()
    all_mentions = lk.get_mentions()
    post = next((m for m in all_mentions if m["id"] == post_id), None)
    if post is None:
        raise HTTPException(404, "no such post")
    start, end = post["time"] - WINDOW_DAYS * 86400, post["time"] + WINDOW_DAYS * 86400
    candles = lk.query(WINDOW_SQL, {"minutes": INTERVALS[interval], "start": start, "end": end})
    # Other Bitcoin posts inside the same 10 days, so the chart can mark them too.
    nearby = [
        {"id": m["id"], "time": m["time"], "text": m["text"]}
        for m in all_mentions
        if start <= m["time"] < end and m["id"] != post_id
    ]
    return {"post": post, "interval": interval, "candles": candles, "nearby": nearby}


def main() -> None:
    print("Elon × Bitcoin dashboard on http://localhost:8001")
    uvicorn.run(app, host="127.0.0.1", port=8001, log_level="warning")


if __name__ == "__main__":
    main()
