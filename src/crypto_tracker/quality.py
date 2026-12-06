"""Data quality checks on the lake.

    uv run python -m crypto_tracker.quality candles --date 2026-12-04   # one UTC day of candles
    uv run python -m crypto_tracker.quality posts                       # the elon_posts dataset
    uv run python -m crypto_tracker.quality gold                        # the gold tables

Each check is an error (the run fails with exit code 1, so a scheduler stops before publishing
bad data) or a warning (reported, but the run passes). Every result is also saved, so the
history of checks can be queried like any other table:

    data/quality/suite=candles/date=2026-12-04/results.parquet     -> view `quality_results`
"""

import argparse
import json
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb

from crypto_tracker.lake import DATA_DIR, connect

DAY = "ts >= $day AND ts < $day + INTERVAL 1 DAY"


@dataclass
class Check:
    name: str
    level: str  # "error" or "warn"
    description: str
    # Returns rows of (subject, value, ok): one row per coin, or a single row for the whole table.
    sql: str
    ok_if_empty: bool = True  # the result when the query returns no rows at all


SUITES: dict[str, list[Check]] = {
    "candles": [
        Check("backfill_complete", "error", "the backfill has >= 99% of the day's 1440 minutes for each coin", f"""
            SELECT s.symbol, coalesce(n, 0), coalesce(n, 0) >= 0.99 * 1440
            FROM (SELECT unnest($symbols) AS symbol) s
            LEFT JOIN (SELECT symbol, count(DISTINCT open_time) AS n FROM candles_backfill WHERE {DAY} GROUP BY symbol)
            USING (symbol)
        """, ok_if_empty=False),
        Check("backfill_gapless", "warn", "the backfill has all 1440 minutes for each coin", f"""
            SELECT s.symbol, coalesce(n, 0), coalesce(n, 0) = 1440
            FROM (SELECT unnest($symbols) AS symbol) s
            LEFT JOIN (SELECT symbol, count(DISTINCT open_time) AS n FROM candles_backfill WHERE {DAY} GROUP BY symbol)
            USING (symbol)
        """),
        Check("backfill_unique", "error", "no minute appears twice in the backfill", f"""
            SELECT symbol, count(*) - count(DISTINCT open_time) AS dupes, dupes = 0
            FROM candles_backfill WHERE {DAY} GROUP BY symbol
        """),
        Check("ohlc_valid", "error", "low <= open/close <= high, prices > 0, volume >= 0 (backfill and live)", f"""
            SELECT symbol || ' (' || source || ')',
                   count(*) FILTER (WHERE low > least(open, close) OR high < greatest(open, close)
                                       OR low <= 0 OR volume < 0) AS bad,
                   bad = 0
            FROM candles WHERE {DAY} GROUP BY symbol, source
        """),
        Check("live_coverage", "warn", "the stream built >= 95% of the day's minutes for each backfilled coin", f"""
            SELECT symbol, count(DISTINCT open_time) / 1440 AS share, share >= 0.95
            FROM candles_live WHERE {DAY} AND symbol IN (SELECT unnest($symbols)) GROUP BY symbol
        """, ok_if_empty=False),
        Check("live_matches_backfill", "warn", ">= 95% of live candles equal Binance's own (close and volume)", f"""
            SELECT l.symbol, avg(CASE WHEN l.close = b.close AND l.volume = b.volume THEN 1 ELSE 0 END) AS share,
                   share >= 0.95
            FROM candles_live l JOIN candles_backfill b USING (symbol, open_time)
            WHERE l.ts >= $day AND l.ts < $day + INTERVAL 1 DAY GROUP BY l.symbol
        """),
    ],
    "posts": [
        Check("posts_not_empty", "error", "the dataset has posts", """
            SELECT 'all', count(*), count(*) > 0 FROM elon_posts
        """, ok_if_empty=False),
        Check("posts_unique", "error", "no (source, id) appears twice in the files", """
            SELECT 'all', count(*) - count(DISTINCT (source, id)) AS dupes, dupes = 0
            FROM read_parquet('{data_dir}/elon_posts/**/*.parquet', hive_partitioning = true)
        """),
        Check("posts_have_time", "error", "every post has a created_at", """
            SELECT 'all', count(*) FILTER (WHERE created_at IS NULL) AS missing, missing = 0 FROM elon_posts
        """),
        Check("posts_have_text", "warn", "every post has text", """
            SELECT 'all', count(*) FILTER (WHERE text IS NULL) AS missing, missing = 0 FROM elon_posts
        """),
    ],
    "gold": [
        Check("mention_impact_not_empty", "error", "every coin has mentions", """
            SELECT coin, count(*), count(*) > 0 FROM mention_impact GROUP BY coin
        """, ok_if_empty=False),
        Check("mention_impact_unique", "error", "one row per (post, coin)", """
            SELECT 'all', count(*) - count(DISTINCT (post_id, coin)) AS dupes, dupes = 0 FROM mention_impact
        """),
        Check("mention_impact_prices_positive", "error", "every price found is > 0", """
            SELECT coin, count(*) FILTER (WHERE least(price_before_5d, price_at_post, price_after_1h,
                                                      price_after_1d, price_after_5d) <= 0) AS bad,
                   bad = 0
            FROM mention_impact GROUP BY coin
        """),
    ],
}


def backfilled_symbols(data_dir: Path) -> list[str]:
    return sorted(p.name.removeprefix("symbol=") for p in (data_dir / "candles").glob("symbol=*"))


def run_suite(suite: str, day: date, data_dir: Path) -> list[dict]:
    con = connect(data_dir)
    params = {"day": day, "symbols": backfilled_symbols(data_dir)}
    checked_at = datetime.now(UTC).replace(tzinfo=None)
    results = []
    for check in SUITES[suite]:
        sql = check.sql.replace("{data_dir}", str(data_dir))
        used = {k: v for k, v in params.items() if f"${k}" in sql}  # DuckDB rejects unused parameters
        try:
            rows = con.execute(sql, used).fetchall() or [("(no rows)", None, check.ok_if_empty)]
        except duckdb.Error as e:
            rows = [(f"query failed: {str(e).splitlines()[0]}", None, False)]
        for subject, value, ok in rows:
            results.append({
                "suite": suite, "day": day, "check_name": check.name, "level": check.level,
                "description": check.description, "subject": subject,
                "value": None if value is None else float(value), "ok": bool(ok), "checked_at": checked_at,
            })
    return results


def save(results: list[dict], suite: str, day: date, data_dir: Path) -> Path:
    """Replace this suite's results for the day (re-running a day overwrites them)."""
    folder = data_dir / "quality" / f"suite={suite}" / f"date={day}"
    folder.mkdir(parents=True, exist_ok=True)
    dest = folder / "results.parquet"
    tmp = folder / f"results.{uuid.uuid4().hex}.tmp"
    with duckdb.connect() as con:
        con.execute("""
            CREATE TABLE results (day DATE, check_name VARCHAR, level VARCHAR, description VARCHAR,
                                  subject VARCHAR, value DOUBLE, ok BOOLEAN, checked_at TIMESTAMP)
        """)
        con.executemany(
            "INSERT INTO results VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [[r["day"], r["check_name"], r["level"], r["description"], r["subject"], r["value"], r["ok"],
              r["checked_at"]] for r in results],
        )
        con.execute(f"COPY results TO '{tmp}' (FORMAT parquet)")
    tmp.replace(dest)
    return dest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("suite", choices=SUITES)
    parser.add_argument("--date", type=date.fromisoformat, default=datetime.now(UTC).date(),
                        help="UTC day to check (YYYY-MM-DD); for posts and gold, the day the results are filed under")
    parser.add_argument("--data-dir", type=Path, default=DATA_DIR)
    args = parser.parse_args()

    results = run_suite(args.suite, args.date, args.data_dir)
    dest = save(results, args.suite, args.date, args.data_dir)

    errors = [r for r in results if not r["ok"] and r["level"] == "error"]
    warnings = [r for r in results if not r["ok"] and r["level"] == "warn"]
    print(f"Quality suite '{args.suite}' for {args.date}: {len(results)} results saved to {dest}\n")
    for r in results:
        status = "ok" if r["ok"] else ("FAIL" if r["level"] == "error" else "warn")
        value = "" if r["value"] is None else f"{r['value']:g}"
        print(f"  {status:<5}{r['check_name']:<32}{r['subject']:<28}{value}")
    for r in errors + warnings:
        print(f"\n{'ERROR' if r['level'] == 'error' else 'Warning'}: {r['check_name']} ({r['subject']}): {r['description']}",
              end="")
    print()
    # Last line is JSON: Airflow's BashOperator pushes it to XCom.
    print(json.dumps({"suite": args.suite, "day": str(args.date), "errors": len(errors), "warnings": len(warnings)}))
    if errors:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
