# Airflow: runs on the laptop, works on AWS

Airflow only handles what runs **once** or **once a day**. Every task is a one-off ECS task
(Fargate) of the project's image with its own command (`python -m crypto_tracker.…`), so the
laptop only starts tasks, waits for them and shows their logs. The streaming services (producer,
candle builder, candle writer, trade writer) are ECS services: they run all the time without
Airflow.

```
 laptop                                AWS
 ┌──────────────────────┐   RunTask    ┌─────────────────────────────────────────────┐
 │ Airflow (compose)    │ ───────────▶ │ ECS cluster "crypto"                         │
 │  backfill_candles    │              │   one-off tasks (task definition crypto-batch)│──▶ S3 lake
 │  backfill_elon_posts │ ──upload──▶ S3 raw/                                         │
 │  daily_compaction    │ ◀──logs───── │   services: producer, candle-builder,         │
 └──────────────────────┘              │             candle-writer, trade-writer ──────│──▶ Kafka (EC2), S3
                                       └─────────────────────────────────────────────┘
```

| DAG | When | What it does |
|---|---|---|
| `backfill_candles` | **once**, when Airflow first sees it; then by hand | Official Binance candles for the top coins into `candles/`. Params: `top`, `since`. Skips what's already in the lake. |
| `backfill_elon_posts` | **once**, when Airflow first sees it; then by hand | Uploads `csv-data/…` to `raw/elon_posts/`, converts it to `elon_posts/`. |
| `daily_compaction` | every day, 00:15 UTC | Merges yesterday's per-minute files in `trades/` and `candles_live/` into one deduplicated file each. Param `day` to compact another day. |

## Running it

Start Airflow only after the AWS side exists (see `infra/README.md`): the two backfills run as
soon as Airflow sees them, and run only that once.

The values below come from the platform stack's outputs. Its state is in S3, so connect to it once:
```bash
terraform -chdir=infra/terraform/platform init \
  -backend-config=bucket=$(terraform -chdir=infra/terraform/bootstrap output -raw state_bucket)
```

1. A profile for the role Terraform made for Airflow, in `~/.aws/config`:
   ```ini
   [profile crypto-airflow]
   role_arn       = <terraform -chdir=infra/terraform/platform output -raw airflow_role_arn>
   source_profile = default
   region         = us-east-1
   ```
   It may only start batch tasks, read their logs and upload to `raw/`. (To use your own
   credentials instead: `AIRFLOW_AWS_PROFILE=default docker compose …`.)
2. The AWS names Airflow needs:
   ```bash
   terraform -chdir=infra/terraform/platform output -raw airflow_env > airflow/aws.env
   ```
3. Start it:
   ```bash
   docker compose -f docker-compose.airflow.yml up -d
   open http://localhost:8081
   ```

## Useful commands

```bash
af() { docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow "$@"; }
af dags trigger backfill_candles -c '{"since": "2026-11"}'      # fetch again, recent months only
af dags trigger daily_compaction -c '{"day": "2026-12-04"}'     # compact a given day
aws logs tail /ecs/crypto --follow --log-stream-name-prefix trade-writer   # a service's logs
```
