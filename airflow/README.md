# Airflow: the batch side of the pipeline

Airflow 3.4 schedules everything that runs *in batches*: backfills, compaction, quality checks,
gold tables and database housekeeping, and it watches the streaming services. The streaming
services themselves (producer → Kafka → candle builder / candle writer / trade archiver) are
long-running processes and stay outside Airflow: a scheduler starts jobs that finish, it doesn't
babysit processes that run forever.

```
                     ┌──────────────────────── streaming (not Airflow) ───────────────────────┐
 Binance WebSocket → producer → Kafka `trades` ─┬→ candle-builder → `candles.1m` → candle-writer → data/candles_live/
                                                └→ trade-archiver → Postgres `trades` (EC2)
                     └─────────────────────────────────────────────────────────────────────────┘
                                        ▲ watched every 15 min by  pipeline_health

 candles_daily (00:00 UTC)        wait for Binance file → backfill day ┐
                                  compact the day's live files ────────┴→ quality checks → publish ─┐ asset: candles
 elon_posts_import (manual)       CSV → Parquet → quality checks → publish ─────────────────────────┤ asset: elon_posts
                                                                                                     ▼
 gold_mention_impact (on assets)  build data/gold/mention_impact.parquet → quality checks → publish   asset: mention_impact
 trades_postgres (00:00 UTC)      partitions ahead · day has trades? · trades_daily_stats · ANALYZE · retention
```

## Running it

```bash
docker compose up -d                                         # Kafka first: Airflow joins its network
docker compose -f docker-compose.airflow.yml up -d --build   # Airflow
open http://localhost:8081                                   # no login (local only: everyone is admin)
```

DAGs start paused; switch them on in the UI. `.env` must contain `PGUSER`, `PGPASSWORD` and
`PGDATABASE` for the Postgres connection (`crypto_postgres`, reached through your laptop's port
mapping to EC2 as `host.docker.internal:5432`).

## The DAGs

| DAG | Schedule | What it does |
|---|---|---|
| `candles_daily` | daily, 00:00 UTC | Waits for Binance's official daily file (sensor, reschedule mode), backfills that day for every coin in the lake, compacts the stream's files for the day, runs the candle quality suite, then refreshes the DuckDB views and publishes the `candles` asset. |
| `elon_posts_import` | manual | Rebuilds `data/elon_posts/` from the CSV export, checks it, publishes `elon_posts`. |
| `gold_mention_impact` | when `candles` or `elon_posts` is updated | Rebuilds the gold table of Elon's BTC/DOGE mentions with the price −5d … +5d, checks it, publishes `mention_impact`. |
| `trades_postgres` | daily, 00:00 UTC (+10 min wait) | Creates the next days' partitions, fails if the day has no trades, builds `trades_daily_stats` (per coin: trades, volume, VWAP, buy share, low, high), ANALYZEs the day, drops partitions older than `trades_retention_days` (off by default). |
| `pipeline_health` | every 15 min | Consumer lag and running members of each group, the age of the newest live candle, recent trades in Postgres. |

## Design decisions

- **Two Python environments.** The project runs in its own venv (`/opt/crypto/.venv`, built from
  `uv.lock`); Airflow keeps its own. Tasks call the project's modules (`python -m crypto_tracker.…`)
  with a `BashOperator`, so the code doesn't depend on Airflow and runs the same from a terminal.
  `src/` is mounted into the containers, so code changes don't need an image rebuild.
- **Write → audit → publish.** Every DAG that changes the lake runs a quality suite before it
  publishes its asset. A failing error-level check stops the run, so downstream DAGs (gold) never
  build on bad data. Results are kept in `data/quality/` (view `quality_results`).
- **Data-aware scheduling.** The gold DAG has no clock: it runs when its inputs (assets) change.
- **Idempotent tasks.** Every task can be re-run for the same day: downloads skip what exists,
  compaction leaves a compacted day alone, stats are replaced per day, partitions use
  `IF NOT EXISTS`. That's what makes retries and `airflow backfill create` safe.
- **The day comes from the data interval** (`data_interval_start | ds`), not from `ds`, which for
  a manual run is the time it was triggered.
- **One writer for `data/crypto.duckdb`**: tasks that rewrite it share the `lake_views` pool,
  which has a single slot.
- **Compaction moved out of the candle writer.** The writer now only writes; `candles_daily`
  compacts each finished day (or by hand: `python -m crypto_tracker.processing.candle_writer --compact 2026-12-04`).

## Useful commands

```bash
af() { docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow "$@"; }
af dags list
af dags trigger elon_posts_import
af backfill create --dag-id candles_daily --from-date 2026-11-01 --to-date 2026-12-01   # past days
af variables set trades_retention_days 30     # turn on retention for Postgres trades
af tasks test candles_daily check_candles 2026-12-04   # run one task, without recording it
```

Every module also runs without Airflow:

```bash
uv run python -m crypto_tracker.quality candles --date 2026-12-04
uv run python -m crypto_tracker.gold.mention_impact
uv run python -m crypto_tracker.health lag
```
