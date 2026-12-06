"""DuckDB views over the Parquet files in data/, so you can query them as tables.

    uv run python -m crypto_tracker.lake        # (re)create data/crypto.duckdb and show a summary
    duckdb data/crypto.duckdb                   # then e.g.  FROM candles WHERE symbol = 'BTCUSDT' LIMIT 5

Views (they store only the query, so they always see the newest files):
    candles_backfill   official Binance candles from the backfill    data/candles/
    candles_live       candles built from the stream, deduplicated   data/candles_live/
    candles            both together, one row per (symbol, open_time); the backfill wins where
                       both have a minute, since its candles are always complete
    elon_posts         Elon Musk's posts from downloaded datasets and the live stream, one row
                       per post   data/elon_posts/ (see crypto_tracker.backfill.elon_posts)
    mention_impact     gold: each post that mentions a coin, with the price around it
                       data/gold/mention_impact.parquet (see crypto_tracker.gold.mention_impact)
    quality_results    every data quality check that has run   data/quality/ (crypto_tracker.quality)

Paths are relative, so run duckdb from the project folder. Re-run this module after the first
live or backfilled files appear, since a source without files is replaced by an empty view.
"""

import argparse
from pathlib import Path

import duckdb

DATA_DIR = Path("data")
DB_FILE = DATA_DIR / "crypto.duckdb"
PRICE = "DECIMAL(38, 10)"

COLUMNS = (
    "symbol, open_time, close_time, ts, open, high, low, close, volume, quote_volume, "
    "taker_buy_volume, taker_buy_quote_volume, trades"
)
EMPTY = f"""
    SELECT NULL::VARCHAR AS symbol, NULL::BIGINT AS open_time, NULL::BIGINT AS close_time,
           NULL::TIMESTAMP AS ts, NULL::{PRICE} AS open, NULL::{PRICE} AS high, NULL::{PRICE} AS low,
           NULL::{PRICE} AS close, NULL::{PRICE} AS volume, NULL::{PRICE} AS quote_volume,
           NULL::{PRICE} AS taker_buy_volume, NULL::{PRICE} AS taker_buy_quote_volume,
           NULL::BIGINT AS trades, NULL::VARCHAR AS source
    WHERE false
"""


def view_sql(data_dir: Path) -> dict[str, str]:
    backfill, live = data_dir / "candles", data_dir / "candles_live"
    views = {"candles_backfill": EMPTY, "candles_live": EMPTY}
    if any(backfill.glob("**/*.parquet")):
        views["candles_backfill"] = f"""
            SELECT {COLUMNS}, 'backfill' AS source
            FROM read_parquet('{backfill}/**/*.parquet', hive_partitioning = true)
        """
    if any(live.glob("**/*.parquet")):
        views["candles_live"] = f"""
            SELECT symbol, open_time, close_time, ts, open, high, low, close, volume, quote_volume,
                   NULL::{PRICE} AS taker_buy_volume, NULL::{PRICE} AS taker_buy_quote_volume,
                   trades, 'live' AS source
            FROM read_parquet('{live}/**/*.parquet', hive_partitioning = true)
            QUALIFY row_number() OVER (PARTITION BY symbol, open_time ORDER BY written_at DESC) = 1
        """
    views["candles"] = """
        SELECT * FROM candles_backfill
        UNION ALL
        SELECT * FROM candles_live l
        WHERE NOT EXISTS (SELECT 1 FROM candles_backfill b WHERE b.symbol = l.symbol AND b.open_time = l.open_time)
    """
    # Elon Musk's posts from downloaded datasets, and later from the live stream
    # (data/elon_posts_live/), with the same columns. One row per post: the most recently
    # fetched copy has the newest counts.
    post_dirs = [d for d in (data_dir / "elon_posts", data_dir / "elon_posts_live") if any(d.glob("**/*.parquet"))]
    if post_dirs:
        views["elon_posts"] = "\nUNION ALL BY NAME\n".join(
            f"SELECT * EXCLUDE (year) FROM read_parquet('{d}/**/*.parquet', hive_partitioning = true, union_by_name = true)"
            for d in post_dirs
        ) + "\nQUALIFY row_number() OVER (PARTITION BY source, id ORDER BY fetched_at DESC NULLS LAST) = 1"
    if (data_dir / "gold" / "mention_impact.parquet").exists():
        views["mention_impact"] = f"SELECT * FROM read_parquet('{data_dir}/gold/mention_impact.parquet')"
    if any((data_dir / "quality").glob("**/*.parquet")):
        views["quality_results"] = f"""
            SELECT * EXCLUDE (date) FROM read_parquet('{data_dir}/quality/**/*.parquet', hive_partitioning = true)
        """
    return views


def create_views(con: duckdb.DuckDBPyConnection, data_dir: Path = DATA_DIR) -> None:
    for name, sql in view_sql(data_dir).items():
        con.execute(f"CREATE OR REPLACE VIEW {name} AS {sql}")


def connect(data_dir: Path = DATA_DIR) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB connection with the views, for use from Python."""
    con = duckdb.connect()
    create_views(con, data_dir)
    return con


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", type=Path, default=DB_FILE)
    parser.add_argument("--data-dir", type=Path, default=DATA_DIR)
    args = parser.parse_args()

    with duckdb.connect(args.db) as con:
        create_views(con, args.data_dir)
        names = ", ".join(view_sql(args.data_dir))
        print(f"Views {names} are in {args.db}\n")
        con.sql("""
            SELECT symbol, source, count(*) AS candles, min(ts) AS first, max(ts) AS last
            FROM candles GROUP BY ALL ORDER BY symbol, source
        """).show(max_rows=1000)


if __name__ == "__main__":
    main()
