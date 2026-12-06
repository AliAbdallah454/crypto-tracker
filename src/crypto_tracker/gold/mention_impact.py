"""Gold table: every Elon Musk post that mentions a coin, with the coin's price around it.

    uv run python -m crypto_tracker.gold.mention_impact

One row per (post, coin), with the price 5 days before, at the post, and 1 hour, 1 day and
5 days after, plus the returns from the post's price. Built from the silver views
(elon_posts, candles) and rebuilt in full each time; it's small (a few hundred rows).

    data/gold/mention_impact.parquet      -> view `mention_impact` (crypto_tracker.lake)
"""

import argparse
import uuid
from pathlib import Path

import duckdb

from crypto_tracker.lake import DATA_DIR, connect

DEFAULT_DEST = DATA_DIR / "gold" / "mention_impact.parquet"

# Same rules as the notebook and the Elon × Bitcoin dashboard. DuckDB's regexes (RE2) have no
# look-behind, so "doge but not @doge" is written as "doge after a non-@, non-word character".
BITCOIN = r"\bbitcoins?\b|\$?\bbtc\b|₿|\bsatoshi"
DOGECOIN = r"\bdoge\s*coins?\b|\$doge\b|\bdogefather\b|Ð"
# Plain "doge" usually means the government department from August 2024 on, so it only counts
# before then, or next to crypto words.
DOGE_WORD = r"(^|[^@\w])doge\b"
CRYPTO_CONTEXT = r"\bcrypto|\bcoins?\b|\bhodl|\bto the moon\b|\bshib|\bbinance|\bcoinbase"
DEPARTMENT_ERA = "2024-08-01"

OFFSETS = {"before_5d": -5 * 1440, "at_post": 0, "after_1h": 60, "after_1d": 1440, "after_5d": 5 * 1440}

BUILD_SQL = f"""
    WITH mentions AS (
        SELECT *, 'BTC' AS coin, 'BTCUSDT' AS symbol FROM elon_posts
        WHERE regexp_matches(text, $bitcoin, 'i')
        UNION ALL
        SELECT *, 'DOGE', 'DOGEUSDT' FROM elon_posts
        WHERE regexp_matches(text, $dogecoin, 'i')
           OR (regexp_matches(text, $doge_word, 'i')
               AND (created_at < TIMESTAMP '{DEPARTMENT_ERA}' OR regexp_matches(text, $crypto_context, 'i')))
    ),
    prices AS MATERIALIZED (
        SELECT symbol, ts, CAST(close AS DOUBLE) AS close FROM candles WHERE symbol IN ('BTCUSDT', 'DOGEUSDT')
    ),
    points AS (
        SELECT m.id, m.coin, m.symbol, o.name, m.created_at + to_minutes(o.minutes) AS t
        FROM mentions m, (VALUES {", ".join(f"('{k}', {v})" for k, v in OFFSETS.items())}) o(name, minutes)
    ),
    -- The last candle at or before each point; it only counts if it is less than an hour old,
    -- so posts from before the coin was listed (or too recent) get NULL instead of a wrong price.
    found AS (
        SELECT p.id, p.coin, p.name, CASE WHEN c.ts > p.t - INTERVAL 1 HOUR THEN c.close END AS price
        FROM points p ASOF LEFT JOIN prices c ON p.symbol = c.symbol AND p.t >= c.ts
    ),
    wide AS (
        SELECT m.id AS post_id, m.coin, m.symbol, m.created_at, m.text, m.url, m.likes, m.views,
               {", ".join(f"max(price) FILTER (WHERE name = '{k}') AS price_{k}" for k in OFFSETS)}
        FROM mentions m JOIN found f ON f.id = m.id AND f.coin = m.coin
        GROUP BY ALL
    )
    SELECT *,
           price_after_1h / price_at_post - 1 AS return_1h,
           price_after_1d / price_at_post - 1 AS return_1d,
           price_after_5d / price_at_post - 1 AS return_5d,
           now()::TIMESTAMP AS built_at
    FROM wide
    ORDER BY created_at, coin
"""


def build(data_dir: Path, dest: Path) -> int:
    con = connect(data_dir)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(f"{dest.name}.{uuid.uuid4().hex}.tmp")
    params = {"bitcoin": BITCOIN, "dogecoin": DOGECOIN, "doge_word": DOGE_WORD, "crypto_context": CRYPTO_CONTEXT}
    # COPY can't take parameters, so build a table first, then write it out.
    con.execute(f"CREATE TEMP TABLE mention_impact_new AS {BUILD_SQL}", params)
    con.execute(f"COPY mention_impact_new TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)")
    tmp.replace(dest)  # atomic: readers see the old table or the new one, never half of it
    return con.execute("SELECT count(*) FROM mention_impact_new").fetchone()[0]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, default=DATA_DIR)
    parser.add_argument("--dest", type=Path, default=None, help=f"default: <data-dir>/gold/{DEFAULT_DEST.name}")
    args = parser.parse_args()

    dest = args.dest or args.data_dir / "gold" / DEFAULT_DEST.name
    rows = build(args.data_dir, dest)
    print(f"Wrote {rows} rows to {dest}")
    with duckdb.connect() as con:
        con.sql(f"""
            SELECT coin, count(*) AS mentions, count(return_1d) AS with_prices,
                   round(median(return_1d) * 100, 2) AS median_1d_pct,
                   round(median(return_5d) * 100, 2) AS median_5d_pct
            FROM read_parquet('{dest}') GROUP BY coin ORDER BY coin
        """).show()


if __name__ == "__main__":
    main()
