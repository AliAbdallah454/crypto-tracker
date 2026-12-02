"""Stream live prices from Binance's public WebSocket API and print them.

No API key is needed. Usage:

    uv run python -m crypto_tracker.ingestion.binance_stream                  # top 100 coins, trades
    uv run python -m crypto_tracker.ingestion.binance_stream --top 20         # top 20 instead
    uv run python -m crypto_tracker.ingestion.binance_stream solusdt bnbusdt  # pick symbols
    uv run python -m crypto_tracker.ingestion.binance_stream --stream ticker  # 24h rolling ticker instead
    uv run python -m crypto_tracker.ingestion.binance_stream --raw            # print the raw JSON
"""

import argparse
import asyncio
import json
import urllib.request

import websockets

# Combined-stream endpoint: one connection, many streams (up to 1024).
BASE_URL = "wss://stream.binance.com:9443/stream?streams="
TICKER_24H_URL = "https://api.binance.com/api/v3/ticker/24hr"
# Undocumented endpoint behind binance.com; its tags mark stablecoins and tokenized stocks.
PRODUCTS_URL = "https://www.binance.com/bapi/asset/v2/public/asset-service/product/get-products"
EXCLUDED_TAGS = {"stablecoin", "bStocks"}
# Always excluded (fiat and stablecoins), and the only filter if the products endpoint is unavailable.
STABLECOINS ={"USDC", "FDUSD", "TUSD", "USDP", "DAI", "USD1", "RLUSD", "U", "EUR", "EURI", "BFUSD", "XUSD", "USDE"}

DEFAULT_TOP = 100


def fetch_json(url: str) -> object:
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.load(resp)


def top_symbols(n: int = DEFAULT_TOP) -> list[str]:
    """The n USDT pairs with the highest 24h quote volume, skipping stablecoins and tokenized stocks."""
    tickers = [t for t in fetch_json(TICKER_24H_URL) if t["symbol"].endswith("USDT")]
    tickers.sort(key=lambda t: float(t["quoteVolume"]), reverse=True)
    excluded = {f"{base}USDT" for base in STABLECOINS}
    try:
        products = fetch_json(PRODUCTS_URL)["data"]
        excluded |= {p["s"] for p in products if EXCLUDED_TAGS & set(p.get("tags") or [])}
    except Exception as e:
        print(f"Could not load Binance product tags ({e}); only skipping known stablecoins")
    return [t["symbol"].lower() for t in tickers if t["symbol"] not in excluded][:n]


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
    parser.add_argument("symbols", nargs="*", help="symbols to stream (default: the current top coins)")
    parser.add_argument("--top", type=int, default=DEFAULT_TOP, help="how many top coins when no symbols are given")
    parser.add_argument("--stream", choices=["trade", "ticker", "miniTicker"], default="trade")
    parser.add_argument("--raw", action="store_true", help="print the raw JSON messages")
    args = parser.parse_args()

    symbols = args.symbols or top_symbols(args.top)
    try:
        asyncio.run(stream_prices(symbols, args.stream, args.raw))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
