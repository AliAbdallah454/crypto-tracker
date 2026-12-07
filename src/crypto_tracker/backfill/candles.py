"""Backfill historical 1-minute candles from Binance into Parquet files.

    uv run python -m crypto_tracker.backfill                     # top 10 coins, full history
    uv run python -m crypto_tracker.backfill --since 2024-01     # only from January 2024
    uv run python -m crypto_tracker.backfill btcusdt ethusdt     # pick coins

Sources, oldest to newest:
  1. monthly zip files on data.binance.vision, for every finished month that has one,
  2. daily zip files for the days after the last monthly file,
  3. the REST API for the rest, up to the last finished minute.
Files already in the lake are skipped, so re-running only fetches what's new. When a more complete
source becomes available (a monthly file replacing daily ones, a daily file replacing a REST
download) the files it replaces are deleted.

The lake is `data/` locally, or S3 when $LAKE_ROOT says so (see crypto_tracker.storage).
Layout, hive-partitioned so DuckDB turns the folder names into columns:
    data/candles/symbol=BTCUSDT/year=2024/month=03/2024-03.parquet          monthly file
    data/candles/symbol=BTCUSDT/year=2026/month=12/2026-12-01.parquet       daily file
    data/candles/symbol=BTCUSDT/year=2026/month=12/2026-12-02.rest.parquet  REST download

Query it with:
    duckdb -c "SELECT * FROM read_parquet('data/candles/**/*.parquet', hive_partitioning=true) LIMIT 5"
"""

import argparse
import csv
import hashlib
import json
import re
import tempfile
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from crypto_tracker import storage
from crypto_tracker.ingestion.binance_stream import top_symbols

FILES_URL = "https://data.binance.vision/"
LIST_URL = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
S3_NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
KLINES_URL = "https://api.binance.com/api/v3/klines"
DEFAULT_TOP = 10
DEFAULT_DIR = storage.lake_path("candles")

# Column order of Binance kline CSVs and REST responses.
COLUMNS = [
    "open_time", "open", "high", "low", "close", "volume", "close_time",
    "quote_volume", "trades", "taker_buy_volume", "taker_buy_quote_volume", "ignore",
]
# Files from 2025 on use microseconds instead of milliseconds; normalize everything to ms.
TO_MS = "CASE WHEN CAST({c} AS BIGINT) >= 100000000000000 THEN CAST({c} AS BIGINT) // 1000 ELSE CAST({c} AS BIGINT) END"
PRICE = "DECIMAL(38, 10)"


@dataclass
class Task:
    symbol: str
    kind: str  # "monthly", "daily" or "rest"
    label: str  # e.g. "2024-03", "2026-12-01", or "2026-12-01..now"
    dest: str | None = None  # target file for zip downloads
    key: str | None = None  # S3 key of the zip file
    start: datetime | None = None  # first minute to fetch, for REST


# --- helpers ---------------------------------------------------------------------------------

def http_get(url: str, retries: int = 4) -> bytes:
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(url, timeout=60) as resp:
                return resp.read()
        except Exception:
            if attempt == retries - 1:
                raise
            time.sleep(2 ** attempt)
    raise AssertionError("unreachable")


def list_keys(prefix: str) -> list[str]:
    """All file names under a prefix in the data.binance.vision bucket (handles pagination)."""
    keys: list[str] = []
    marker = ""
    while True:
        query = urllib.parse.urlencode({"prefix": prefix, "marker": marker})
        root = ET.fromstring(http_get(f"{LIST_URL}?{query}"))
        batch = [el.text for el in root.findall("s3:Contents/s3:Key", S3_NS) if el.text]
        keys += batch
        if root.findtext("s3:IsTruncated", namespaces=S3_NS) != "true" or not batch:
            return keys
        marker = batch[-1]


def month_dir(root: str, symbol: str, year: int, month: int) -> str:
    return f"{root}/symbol={symbol}/year={year}/month={month:02d}"


def write_parquet(csv_path: Path, dest: str) -> int:
    """Convert a Binance kline CSV to Parquet with clean types. Returns the number of rows."""
    columns = ", ".join(f"'{c}': 'VARCHAR'" for c in COLUMNS)
    with storage.connect() as con:
        # Written all at once: a crash never leaves a half-written file behind.
        return storage.copy_to(con, f"""
                SELECT
                    {TO_MS.format(c="open_time")} AS open_time,
                    {TO_MS.format(c="close_time")} AS close_time,
                    make_timestamp({TO_MS.format(c="open_time")} * 1000) AS ts,
                    CAST(open AS {PRICE}) AS open,
                    CAST(high AS {PRICE}) AS high,
                    CAST(low AS {PRICE}) AS low,
                    CAST(close AS {PRICE}) AS close,
                    CAST(volume AS {PRICE}) AS volume,
                    CAST(quote_volume AS {PRICE}) AS quote_volume,
                    CAST(trades AS BIGINT) AS trades,
                    CAST(taker_buy_volume AS {PRICE}) AS taker_buy_volume,
                    CAST(taker_buy_quote_volume AS {PRICE}) AS taker_buy_quote_volume
                FROM read_csv('{csv_path}', header = false, columns = {{{columns}}})
                WHERE TRY_CAST(open_time AS BIGINT) IS NOT NULL  -- skip a header row, if any
                ORDER BY open_time
        """, dest)


# --- planning --------------------------------------------------------------------------------

def plan(symbol: str, root: str, since: date | None) -> list[Task]:
    """Work out which files a symbol still needs, from its first available month up to now."""
    with storage.connect() as con:
        existing = set(storage.glob(con, f"{root}/symbol={symbol}/**/*.parquet"))
    tasks: list[Task] = []
    covered_until: date | None = None  # first day not covered by monthly/daily files

    monthly = sorted(k for k in list_keys(f"data/spot/monthly/klines/{symbol}/1m/") if k.endswith(".zip"))
    for key in monthly:
        y, m = map(int, re.search(r"(\d{4})-(\d{2})\.zip$", key).groups())
        covered_until = (date(y, m, 28) + timedelta(days=4)).replace(day=1)
        if since and date(y, m, 1) < since.replace(day=1):
            continue
        dest = f"{month_dir(root, symbol, y, m)}/{y}-{m:02d}.parquet"
        if dest not in existing:
            tasks.append(Task(symbol, "monthly", f"{y}-{m:02d}", dest=dest, key=key))

    # Daily files only for the months after the last monthly file (or all, for a brand-new coin).
    today = datetime.now(UTC).date()
    if covered_until:
        prefixes, d = [], covered_until
        while d <= today:
            prefixes.append(f"data/spot/daily/klines/{symbol}/1m/{symbol}-1m-{d:%Y-%m}")
            d = (d.replace(day=28) + timedelta(days=4)).replace(day=1)
    else:
        prefixes = [f"data/spot/daily/klines/{symbol}/1m/"]
    for prefix in prefixes:
        for key in sorted(k for k in list_keys(prefix) if k.endswith(".zip")):
            day = date.fromisoformat(re.search(r"(\d{4}-\d{2}-\d{2})\.zip$", key).group(1))
            covered_until = day + timedelta(days=1)
            if since and day < since:
                continue
            dest = f"{month_dir(root, symbol, day.year, day.month)}/{day}.parquet"
            if dest not in existing:
                tasks.append(Task(symbol, "daily", str(day), dest=dest, key=key))

    # Everything after the last daily file comes from the REST API (always re-fetched: it grows).
    rest_from = max(d for d in (covered_until, since) if d) if (covered_until or since) else today
    tasks.append(Task(symbol, "rest", f"{rest_from}..now",
                      start=datetime(rest_from.year, rest_from.month, rest_from.day, tzinfo=UTC)))
    return tasks


# --- running ---------------------------------------------------------------------------------

def run_zip(task: Task) -> int:
    """Download one zip, verify its checksum, and convert the CSV inside to Parquet."""
    data = http_get(FILES_URL + task.key)
    expected = http_get(FILES_URL + task.key + ".CHECKSUM").decode().split()[0]
    if hashlib.sha256(data).hexdigest() != expected:
        raise ValueError("checksum mismatch")
    with tempfile.TemporaryDirectory() as tmp:
        zip_path = Path(tmp) / "data.zip"
        zip_path.write_bytes(data)
        with zipfile.ZipFile(zip_path) as zf:
            name = zf.namelist()[0]
            zf.extract(name, tmp)
        return write_parquet(Path(tmp) / name, task.dest)


def run_rest(task: Task, root: str) -> int:
    """Fetch finished candles from task.start until now via REST, one Parquet file per UTC day."""
    now_ms = int(time.time() * 1000)
    start_ms = int(task.start.timestamp() * 1000)
    rows: list[list] = []
    while start_ms < now_ms:
        query = urllib.parse.urlencode({"symbol": task.symbol, "interval": "1m", "startTime": start_ms, "limit": 1000})
        batch = json.loads(http_get(f"{KLINES_URL}?{query}"))
        if not batch:
            break
        rows += [r for r in batch if r[6] < now_ms]  # drop the minute that is still in progress
        start_ms = batch[-1][0] + 60_000

    by_day: dict[date, list[list]] = {}
    for r in rows:
        by_day.setdefault(datetime.fromtimestamp(r[0] / 1000, UTC).date(), []).append(r)
    with tempfile.TemporaryDirectory() as tmp:
        for day, day_rows in by_day.items():
            csv_path = Path(tmp) / f"{day}.csv"
            with open(csv_path, "w", newline="") as f:
                csv.writer(f).writerows(day_rows)
            write_parquet(csv_path, f"{month_dir(root, task.symbol, day.year, day.month)}/{day}.rest.parquet")
    return len(rows)


def run_task(task: Task, root: str) -> int:
    return run_rest(task, root) if task.kind == "rest" else run_zip(task)


def clean_up(root: str, symbol: str) -> int:
    """Delete files that a more complete source now covers. Returns how many were removed."""
    with storage.connect() as con:
        by_month: dict[str, list[str]] = {}
        for f in storage.glob(con, f"{root}/symbol={symbol}/year=*/month=*/*.parquet"):
            folder, name = f.rsplit("/", 1)
            by_month.setdefault(folder, []).append(name)
    superseded = []
    for folder, names in by_month.items():
        has_monthly = any(re.fullmatch(r"\d{4}-\d{2}\.parquet", n) for n in names)
        daily_days = {n.removesuffix(".parquet") for n in names if re.fullmatch(r"\d{4}-\d{2}-\d{2}\.parquet", n)}
        for n in names:
            is_monthly = re.fullmatch(r"\d{4}-\d{2}\.parquet", n)
            is_rest = n.endswith(".rest.parquet")
            if (has_monthly and not is_monthly) or (is_rest and n.removesuffix(".rest.parquet") in daily_days):
                superseded.append(f"{folder}/{n}")
    storage.delete(superseded)
    return len(superseded)


def summarize(root: str) -> None:
    pattern = f"{root}/**/*.parquet"
    with storage.connect() as con:
        if not storage.glob(con, pattern):
            print("No candles in the lake yet.")
            return
        rows = con.execute(f"""
            SELECT symbol, count(*) AS candles, min(ts) AS first, max(ts) AS last
            FROM read_parquet('{pattern}', hive_partitioning = true)
            GROUP BY symbol ORDER BY candles DESC
        """).fetchall()
    print(f"\n{'symbol':<12}{'candles':>12}   {'first (UTC)':<20}{'last (UTC)':<20}")
    for symbol, n, first, last in rows:
        print(f"{symbol:<12}{n:>12,}   {first:%Y-%m-%d %H:%M}    {last:%Y-%m-%d %H:%M}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("symbols", nargs="*", help="symbols to backfill (default: the current top coins)")
    parser.add_argument("--top", type=int, default=DEFAULT_TOP, help="how many top coins when no symbols are given")
    parser.add_argument("--since", help="start month (YYYY-MM) or day (YYYY-MM-DD); default: full history")
    parser.add_argument("--data-dir", default=DEFAULT_DIR)
    parser.add_argument("--workers", type=int, default=8, help="parallel downloads")
    args = parser.parse_args()

    since = None
    if args.since:
        since = date.fromisoformat(args.since if len(args.since) > 7 else args.since + "-01")
    symbols = [s.upper() for s in (args.symbols or top_symbols(args.top))]
    print(f"Backfilling {len(symbols)} coins into {args.data_dir}/: {', '.join(symbols)}")

    with ThreadPoolExecutor(args.workers) as pool:
        plans = dict(zip(symbols, pool.map(lambda s: plan(s, args.data_dir, since), symbols)))
        tasks = [t for ts in plans.values() for t in ts]
        counts = {k: sum(t.kind == k for t in tasks) for k in ("monthly", "daily", "rest")}
        print(f"To fetch: {counts['monthly']} monthly files, {counts['daily']} daily files, "
              f"{counts['rest']} REST ranges (already-downloaded files are skipped)")

        futures = {pool.submit(run_task, t, args.data_dir): t for t in tasks}
        done = failed = candles = 0
        started = time.monotonic()
        for future in as_completed(futures):
            task = futures[future]
            done += 1
            try:
                candles += future.result()
            except Exception as e:
                failed += 1
                print(f"  FAILED {task.symbol} {task.kind} {task.label}: {str(e).splitlines()[0]}")
            if done % 25 == 0 or done == len(tasks):
                print(f"  [{done}/{len(tasks)}] {candles:,} candles written, {time.monotonic() - started:.0f}s")

    removed = sum(clean_up(args.data_dir, s) for s in symbols)
    if removed:
        print(f"Removed {removed} files superseded by more complete ones")
    print(f"Done: {len(tasks) - failed} succeeded, {failed} failed" + (" (re-run to retry)" if failed else ""))
    summarize(args.data_dir)
    if failed:
        raise SystemExit(1)  # so a scheduler (Airflow) sees the run as failed and retries it


if __name__ == "__main__":
    main()
