"""Stream live prices from Binance's public WebSocket API and print them.

No API key is needed. Usage:

    uv run python -m crypto_tracker.binance_stream                  # top 10 coins, trades
    uv run python -m crypto_tracker.binance_stream solusdt bnbusdt  # pick symbols
    uv run python -m crypto_tracker.binance_stream --stream ticker  # 24h rolling ticker instead
    uv run python -m crypto_tracker.binance_stream --raw            # print the raw JSON
"""

import argparse
import asyncio
import json

import websockets

# Combined-stream endpoint: one connection, many streams.
BASE_URL = "wss://stream.binance.com:9443/stream?streams="

DEFAULT_SYMBOLS = [
    "btcusdt", "ethusdt", "zecusdt", "solusdt", "bnbusdt",
    "xrpusdt", "nearusdt", "hypeusdt", "pepeusdt", "trxusdt",
]


def build_url(symbols: list[str], stream: str) -> str:
    return BASE_URL + "/".join(f"{s.lower()}@{stream}" for s in symbols)


def summarize(stream: str, data: dict) -> str:
    if stream == "trade":
        side = "SELL" if data["m"] else "BUY"  # m = buyer is the market maker
        return f"{data['s']:<10} {side:<4} price={data['p']} qty={data['q']} time={data['T']}"
    if stream == "ticker":
        return (
            f"{data['s']:<10} last={data['c']} change={data['P']}% "
            f"high={data['h']} low={data['l']} vol={data['v']}"
        )
    # miniTicker
    return f"{data['s']:<10} close={data['c']} open={data['o']} high={data['h']} low={data['l']}"


async def stream_prices(symbols: list[str], stream: str, raw: bool) -> None:
    url = build_url(symbols, stream)
    print(f"Connecting to {url}")
    # websockets reconnects automatically when iterating over connect().
    async for ws in websockets.connect(url, ping_interval=20):
        try:
            async for message in ws:
                payload = json.loads(message)  # {"stream": "...", "data": {...}}
                if raw:
                    print(json.dumps(payload))
                else:
                    print(summarize(stream, payload["data"]))
        except websockets.ConnectionClosed:
            print("Connection closed, reconnecting...")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("symbols", nargs="*", default=DEFAULT_SYMBOLS)
    parser.add_argument("--stream", choices=["trade", "ticker", "miniTicker"], default="trade")
    parser.add_argument("--raw", action="store_true", help="print the raw JSON messages")
    args = parser.parse_args()

    try:
        asyncio.run(stream_prices(args.symbols, args.stream, args.raw))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
