# crypto-tracker

Live crypto trades from Binance flow through Kafka into an S3 data lake, next to historical
candles and Elon Musk's posts. This makes it possible to ask questions like "what did the price
do after he posted about it?".

```
                        ┌──────────────────────── Kafka ─────────────────────────┐
 Binance ──websocket──▶ │ producer ──▶ trades ──▶ candle-builder ──▶ candles.1m   │
                        └───────────────│──────────────────────────────│─────────┘
                                        ▼                              ▼
                                   trade-writer                  candle-writer
                                        │                              │
                                        ▼                              ▼
 S3 lake          trades/  (bronze)            candles_live/  (silver)
 (Parquet)        candles/ (bronze, backfill)  elon_posts/    (bronze, backfill)
                        ▲
                        └── Airflow (laptop): one-time backfills, nightly compaction
```

## Kafka, in this project

Two topics, 6 partitions each. A trade's key is its symbol, so all trades of a coin land in the
same partition, in order. That's what lets a candle builder see every trade of a coin.

```
topic: trades (7 days retention)          consumer groups (each reads EVERYTHING, independently)

 partition 0  BTC BTC BTC ETH ...   ───┬─▶ candle-builder  ─ builds 1-minute candles
 partition 1  SOL SOL XRP ...       ───┤                     ─▶ publishes to candles.1m
 partition 2  DOGE ...              ───┼─▶ trade-writer    ─ every trade ─▶ S3 trades/
   ...                                 │
 partition 5  ...                   ───┘   (inside a group, partitions are split between its
                                            members: 2 members → 3 partitions each)

topic: candles.1m (30 days retention) ───▶ candle-writer   ─ closed candles ─▶ S3 candles_live/
```

- **One ECS service per consumer group.** To scale a group, raise its service's task count, up
  to 6 (one per partition).
- **Offsets are committed only after the batch is written to S3.** A crash means re-reading a
  few records, never losing them. The nightly compaction removes the duplicates
  (at-least-once delivery plus deduplication).
- **Writers flush every 60 s and on shutdown (SIGTERM).** So a Fargate Spot interruption loses
  nothing.

## Where things run

```
 AWS (default VPC, us-east-1)                                       laptop
 ┌──────────────────────────────────────────────────────────┐      ┌──────────────────┐
 │ EC2 t4g.small: Kafka (KRaft, single broker, EBS volume)   │◀─SSM─│ tunnel :9094     │
 │ ECS Fargate Spot: producer, candle-builder,               │      │                  │
 │                   candle-writer, trade-writer             │      │ Airflow          │
 │ ECS one-off tasks (crypto-batch) ◀────────── RunTask ─────│──────│  backfills       │
 │ S3: the lake                                              │      │  compaction      │
 │ ECR: one image; every service runs `python -m …` on it    │      └──────────────────┘
 └──────────────────────────────────────────────────────────┘
```

## Layout

| Path | What |
|---|---|
| `src/crypto_tracker/ingestion` | Binance WebSocket → `trades` topic |
| `src/crypto_tracker/processing` | candle builder, lake writers (`lake_writer.py` is the shared base) |
| `src/crypto_tracker/backfill` | historical candles (Binance), Elon posts (CSV → Parquet) |
| `src/crypto_tracker/storage.py` | the same lake code for `data/` (local) and `s3://` (`$LAKE_ROOT`) |
| `src/crypto_tracker/dashboards`, `gold`, `quality.py`, `health.py` | analysis and checks (local for now) |
| `airflow/` | DAGs that start ECS tasks on AWS ([airflow/README.md](airflow/README.md)) |
| `infra/terraform/` | `bootstrap` (by hand), `ecr` and `platform` (CI/CD) ([infra/terraform/README.md](infra/terraform/README.md)) |
| `.github/workflows` | CI (lint, image build, terraform validate); Deploy (plan on PRs, apply on main) |

## Run it locally

```bash
uv sync
docker compose up -d                                              # Kafka + UI on :8080
uv run python -m crypto_tracker.ingestion.producer --top 10
uv run python -m crypto_tracker.processing.candles
uv run python -m crypto_tracker.processing.trade_writer
uv run python -m crypto_tracker.processing.candle_writer
uv run python -m crypto_tracker.backfill.candles --top 10
uv run python -m crypto_tracker.dashboards.candles                # http://localhost:8000
```

The lake goes to `data/`. Set `LAKE_ROOT=s3://bucket` to use S3 instead.

## Deploy to AWS

Apply `infra/terraform/bootstrap` once by hand. After that, every merge to `main` deploys:
apply the ECR stack, build the image, apply the platform stack.
Details are in [infra/terraform/README.md](infra/terraform/README.md). It costs about $50/month.

## Trade-offs

Choices made to keep it cheap and simple, to improve step by step.

| # | Trade-off | Why, for now | Fix later |
|---|---|---|---|
| 1 | **One Kafka broker** on one EC2 instance | ~$15/mo instead of MSK's ~$100+ | MSK, or 3 brokers in 3 zones with replication 3 |
| 2 | **One producer, one WebSocket.** A restart leaves a gap in the trades | Two producers would publish every trade twice | Deduplicate on `trade_id` downstream and run two |
| 3 | **Small files all day** (one per writer per minute), merged at night | Simple, and data lands in the lake within ~1 minute | Fine at this volume; Iceberg/Delta if queries slow down |
| 4 | **Duplicates until compaction** (at-least-once) | Exactly-once Kafka → S3 is much harder | Read through a deduplicating view |
| 5 | **Public IPs, default VPC, no NAT** | A NAT gateway is ~$32/mo; nothing accepts inbound traffic | Private subnets and VPC endpoints |
| 6 | **Fargate Spot** for the services | ~70% cheaper; a writer flushes on interruption | On-demand for the producer |
| 7 | **Airflow on the laptop.** Compaction only runs while it's on and SSO is valid | No always-on Airflow bill | EventBridge Scheduler for compaction, or MWAA |
| 8 | **Kafka's startup script only runs at first boot** | Kept to one EC2 instance | Launch template plus an Auto Scaling group of 1 |
| 9 | **Bootstrap Terraform state on the laptop** | The bucket for state didn't exist yet | Move it into the state bucket |
| 10 | **Broad apply role** (PowerUserAccess + IAM on `crypto-*`) | Easy to grow the stacks | Limit it to the services used |
| 11 | **Deploy doesn't wait for CI**; the laptop can still apply | Single developer | Protect `main`; a read-only human role |
| 12 | **No alerts** | Logs and the ECS console suffice for now | CloudWatch alarms → SNS email |
| 13 | **Postgres archiver, dashboards, gold table, quality checks are local only** | Focus on the streaming path first | Run them on ECS (dashboards) and in Airflow (quality, gold) |
