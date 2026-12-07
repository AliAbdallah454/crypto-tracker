# Deploying crypto-tracker on AWS

What was built on the `aws-deployment` branch, how it fits together, and what is still missing
before a `git push` deploys everything on its own, with nobody running commands by hand.

- Branch: `aws-deployment` (created from `airflow-migration`), commit `cdfc5d8`, **not pushed**:
  the repository has no git remote yet.
- **Nothing has been created on AWS yet.** The Terraform was validated and planned (read-only)
  against account `216989107672` in `us-east-1`, never applied.

---

## 1. What the system looks like

```
                        default VPC (no NAT gateway, no load balancer)
 Binance ──websocket──▶ ┌──────────────────── ECS cluster "crypto" (Fargate Spot) ─────────────────────┐
                        │ producer ──▶ Kafka (EC2 t4g.small, KRaft single node, EBS data volume)        │
                        │                │ trades                        │ candles.1m                   │
                        │                ├──▶ candle-builder ────────────┘                              │
                        │                │                                └──▶ candle-writer ──▶ S3 candles_live/  (silver)
                        │                └──▶ trade-writer ──────────────────────────────────▶ S3 trades/        (bronze)
                        │                                                                               │
                        │ one-off tasks, started by Airflow on the laptop:                              │
                        │   backfill_candles ───────────────────────────────────────────▶ S3 candles/       (bronze)
                        │   backfill_elon_posts (CSV uploaded to S3 raw/ first) ────────▶ S3 elon_posts/    (bronze)
                        │   daily_compaction, 00:15 UTC: merges yesterday's files in trades/ and candles_live/
                        └───────────────────────────────────────────────────────────────────────────────┘

 GitHub push to main ──▶ CI (lint, imports, image build, terraform validate)
                    └──▶ Deploy: build image ─▶ ECR (:<commit>, :latest) ─▶ force new deployment of the services
```

| Runs where | What |
|---|---|
| **AWS, always on** | Kafka (EC2), producer, candle-builder, candle-writer, trade-writer (ECS services) |
| **AWS, on demand** | Backfills and compaction: one-off ECS tasks from the `crypto-batch` task definition |
| **AWS, storage** | S3 lake, ECR images, CloudWatch logs (`/ecs/crypto`) |
| **Laptop** | Airflow (decides when the one-off tasks run), Terraform (applied by hand) |
| **GitHub** | CI on every PR and push; deploy on push to `main` |

---

## 2. Everything that was done

### 2.1 One image for the whole project
- **`Dockerfile`** (repo root): `python:3.12-slim` + uv; installs exactly `uv.lock`, then the
  project (dependencies in their own layer, so a code change doesn't reinstall them). Runs as a
  non-root user. DuckDB's `httpfs` extension (S3 access) is baked in, so tasks don't download
  it at start.
- Every ECS service and every Airflow task runs this image with its own command, e.g.
  `["python", "-m", "crypto_tracker.processing.trade_writer"]`.
- **`.dockerignore`** keeps data, secrets, `.venv`, `airflow/`, `infra/` out of the build.

### 2.2 The lake can live on S3
- **`src/crypto_tracker/storage.py`** (new): `$LAKE_ROOT` chooses where the lake is: `data`
  (default, the laptop) or `s3://<bucket>` (set in the ECS task definitions). It gives DuckDB
  the credentials boto3 finds (the ECS task role on AWS, your profile on the laptop), and
  provides `glob`, `copy_to` (atomic write: temp file + rename locally, single upload on S3) and
  `delete`. `AWS_ENDPOINT_URL` points it at an S3-compatible server, which is how it was tested.
- Same layout locally and on S3:

  | Path | Layer | Written by |
  |---|---|---|
  | `trades/date=YYYY-MM-DD/` | bronze | trade-writer (new), compacted daily |
  | `candles/symbol=…/year=…/month=…/` | bronze | candle backfill |
  | `elon_posts/source=x/year=…/` | bronze | posts import |
  | `candles_live/date=YYYY-MM-DD/` | silver | candle-writer, compacted daily |
  | `raw/elon_posts/` | landing | Airflow uploads the CSVs here |

### 2.3 Code changes
| File | Change |
|---|---|
| `processing/lake_writer.py` (new) | The consumer logic both writers share: buffer, write one Parquet part per day every minute, commit offsets only after the write, flush on partition revoke and on SIGTERM (what ECS sends before stopping a task). Plus `compact_day`: merges a finished day's parts into one deduplicated `data.parquet`, safe to re-run. |
| `processing/trade_writer.py` (new) | Consumer group `trade-writer`: every trade from `trades` into `trades/` (bronze). `--compact DAY`. |
| `processing/candle_writer.py` | Now a thin wrapper over `lake_writer` (same CLI, same `--compact`). |
| `backfill/candles.py` | Writes through `storage`; lists what's already in the lake once per coin instead of checking file by file (cheap on S3). |
| `backfill/elon_posts.py` | `--csv-dir` can be `s3://…`; writes new files then deletes the old ones (no folder rename on S3). |
| producer, candles, candle/trade writers, archiver, health | `--bootstrap` defaults to `$KAFKA_BOOTSTRAP`. `health` watches `trade-writer` instead of `trade-archiver`. |
| `pyproject.toml` / `uv.lock` | Added `boto3`. |

### 2.4 Terraform: two stacks in `infra/terraform/`
**`ecr/`** (apply first)
- ECR repository `crypto-tracker`: scan on push, keeps the last 10 images.
- IAM role `crypto-github-deploy`, assumed by GitHub Actions through OIDC (no AWS keys
  anywhere), only from the `main` branch of the repository you name. May push to the repository
  and update the services of cluster `crypto`. Reuses the GitHub OIDC provider your account
  already has (`create_github_oidc_provider = false`).

**`platform/`** (apply second, once an image exists)
| File | Creates |
|---|---|
| `network.tf` | Nothing new: looks up the **default VPC** and its subnets (skips `use1-az3`, where Fargate isn't offered). Two security groups: tasks (no inbound), Kafka (9092 from the tasks only). |
| `s3.tf` | Lake bucket `crypto-lake-<account>-<region>`: private, encrypted, aborts unfinished uploads. |
| `kafka.tf` + `kafka-user-data.sh.tftpl` | EC2 instance (Amazon Linux 2023, arm64 picked from the instance type) running `apache/kafka:4.0.0` in Docker, KRaft single node; Kafka's data on a separate 30 GB gp3 volume, so the instance can be replaced without losing topics. Two listeners: the private IP for ECS, `localhost:9094` for the laptop through SSM. Creates the `trades` and `candles.1m` topics. No SSH, only SSM. |
| `ecs.tf` | Cluster `crypto` (Fargate + Fargate Spot); services `producer`, `candle-builder`, `candle-writer`, `trade-writer` (one per process / consumer group), each with a circuit breaker that rolls back a crashing deploy; the producer deploys stop-then-start so two never publish twice. Task definition `crypto-batch` (1 vCPU, 4 GB) for Airflow's one-off tasks. Log group `/ecs/crypto`, 14 days. |
| `iam.tf` | Execution role (pull image, write logs) and task role (read/write the lake). |
| `airflow.tf` | Role `crypto-airflow` for the laptop's Airflow: may only run `crypto-batch` tasks, follow them, read their logs and upload to `raw/`. |
| `outputs.tf` | Bucket, Kafka IP and instance, the SSM tunnel command, Airflow's role, and `airflow_env` (the file Airflow reads). |

Cost choices: default VPC, public IPs instead of a NAT gateway (~$32/month saved), no load
balancers, Fargate Spot (~70% cheaper), short log retention. Estimated **~$50/month**
(details in `infra/README.md`), about $15 of it the public IPv4 addresses of the four tasks.

### 2.5 Airflow, simplified
- Uses the **stock** `apache/airflow:3.4.0-python3.12` image (it already includes the Amazon
  provider): `airflow/Dockerfile` and the project venv inside Airflow are gone.
- Every task is an `EcsRunTaskOperator` (`airflow/dags/common.py`): starts a one-off ECS task,
  waits for it, streams its CloudWatch logs into the Airflow task log.
- Three DAGs replace the previous five:

  | DAG | When | Does |
  |---|---|---|
  | `backfill_candles` | **once**, when Airflow first sees it; then only by hand | Binance history for the top coins into `candles/`. Params `top`, `since`. |
  | `backfill_elon_posts` | **once**, then only by hand | Uploads `csv-data/…` to `raw/elon_posts/`, converts to `elon_posts/`. |
  | `daily_compaction` | 00:15 UTC daily | Compacts yesterday in `trades/` and `candles_live/`. Param `day`. |
- `docker-compose.airflow.yml`: mounts `~/.aws` and uses profile `$AIRFLOW_AWS_PROFILE`
  (default `crypto-airflow`), reads `airflow/aws.env`; no longer joins Kafka's network or talks
  to Postgres.
- **Your local Airflow was stopped** (`docker compose -p crypto-airflow stop`, history kept),
  so the run-once DAGs don't fire before AWS exists.

### 2.6 CI/CD in `.github/workflows/`
- **`ci.yml`**, every PR and push to `main`: ruff, "every module imports", image build (not
  pushed), `terraform fmt -check` and `validate` of both stacks. Never touches AWS.
- **`deploy.yml`**, push to `main` touching `src/`, `pyproject.toml`, `uv.lock` or the
  `Dockerfile` (or by hand): OIDC login, build, push `:<commit>` and `:latest`, force a new
  deployment of every service in the cluster, wait until they are stable. If the platform stack
  doesn't exist yet, it only pushes the image.

### 2.7 How it was tested
- Against a local S3-compatible server (SeaweedFS): trade writer wrote 3.5M real trades from
  local Kafka; compaction removed exactly the 400k duplicates created on purpose and was a no-op
  when re-run; candle backfill (2 coins, Oct to Dec) skipped existing files on re-run and deleted
  a superseded file; posts import gave 55,099 posts, no duplicates, also after a re-run.
- The built image ran the trade writer against local Kafka and S3 as PID 1; `docker stop`
  (SIGTERM) made it flush, commit and exit 0, which is what ECS relies on.
- Local mode (`data/`) still works: compaction, posts import, backfill.
- `terraform validate` on both stacks; `terraform plan` on `ecr` (4 to add) and a targeted plan
  on `platform` (default VPC, subnet, AMI and instance type all resolved).
- All three DAGs parse in the stock Airflow image; the `day` template renders.
- **Not tested:** anything that only exists after `terraform apply` (real ECS tasks, the Kafka
  instance's first boot, IAM permissions in practice, the GitHub workflows on GitHub).

### 2.8 Not on AWS yet
- The **Postgres trade archiver** (`trade_archiver.py`): its database sits behind the laptop's
  port mapping. On AWS it would be one more service plus the password in Secrets Manager.
- **Quality checks, the gold table and the dashboards** still read the local `data/`.

---

## 3. First deployment (by hand, once)

```bash
# 0. Put the code on GitHub and merge the branch (deploys only run from main)
git remote add origin git@github.com:<you>/<repo>.git
git push -u origin main airflow-migration aws-deployment     # then open and merge a PR into main

# 1. ECR + the deploy role
cd infra/terraform/ecr
cp terraform.tfvars.example terraform.tfvars                  # github_repository = "<you>/<repo>"
terraform init && terraform apply

# 2. GitHub > Settings > Secrets and variables > Actions > Variables
#      AWS_REGION          = us-east-1
#      AWS_DEPLOY_ROLE_ARN = $(terraform output -raw github_deploy_role_arn)
#    then Actions > Deploy > Run workflow: builds and pushes the first image

# 3. Everything that runs
cd ../platform
terraform init && terraform apply

# 4. Airflow on the laptop (airflow/README.md)
#    ~/.aws/config:  [profile crypto-airflow] role_arn = $(terraform output -raw airflow_role_arn), source_profile = default
terraform output -raw airflow_env > ../../../airflow/aws.env
cd ../../.. && docker compose -f docker-compose.airflow.yml up -d   # the two backfills start now
```

From then on, a push to `main` that changes the code rebuilds the image and redeploys the
services by itself.

---

## 4. What's still manual, and how to make it automatic

Today **code** deploys itself; **infrastructure** and **Airflow** don't. In order of value:

### 4.1 CI must gate the deploy
`ci.yml` and `deploy.yml` both start on a push to `main` and run **independently**: broken
code can be deployed while CI is still failing.

- In GitHub, protect `main` (Settings > Rules): changes only through pull requests, and the
  `python`, `image` and `terraform` checks must pass.
- And make the deploy wait for CI on the pushed commit, either by putting the deploy job in
  `ci.yml` with `needs: [python, image, terraform]` and `if: github.ref == 'refs/heads/main'`,
  or by triggering it with `on: workflow_run: { workflows: [CI], types: [completed] }` and
  `if: github.event.workflow_run.conclusion == 'success'`.
- Add real tests (`pytest`) so "CI passed" means something: `lake_writer` (batching, dates,
  compaction dedupe) and `storage` on the local filesystem need no AWS at all.

### 4.2 Terraform state on S3 (needed before CI can run Terraform)
State is a local `terraform.tfstate` file: only your laptop knows what exists. CI needs to share it.

```bash
BUCKET=crypto-tfstate-216989107672
aws s3api create-bucket --bucket $BUCKET --region us-east-1
aws s3api put-bucket-versioning --bucket $BUCKET --versioning-configuration Status=Enabled
aws s3api put-public-access-block --bucket $BUCKET --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
```
In each stack's `terraform {}` block:
```hcl
backend "s3" {
  bucket       = "crypto-tfstate-216989107672"
  key          = "platform/terraform.tfstate"   # "ecr/terraform.tfstate" in the ecr stack
  region       = "us-east-1"
  use_lockfile = true                            # S3-native locking, no DynamoDB table needed
}
```
then `terraform init -migrate-state` in each folder. Versioning lets you recover a broken state.

### 4.3 Terraform in the pipeline
A `terraform.yml` workflow: **plan** on pull requests (so the PR shows what will change) and
**apply** on `main`, behind a GitHub **environment** `production` with yourself as required
reviewer (a click before anything changes on AWS).

It needs two more OIDC roles in the `ecr` stack, like `crypto-github-deploy`:
- `crypto-github-plan`: trust `repo:<you>/<repo>:pull_request`; `ReadOnlyAccess` plus
  read/write of the state bucket (plan writes the lock file).
- `crypto-github-apply`: trust `repo:<you>/<repo>:environment:production`; enough to manage
  everything in `platform` (IAM roles, EC2, ECS, S3, logs, SSM parameter read). Broad by
  nature; the environment approval is what keeps it in check.

```yaml
on:
  pull_request: { paths: [infra/**] }
  push: { branches: [main], paths: [infra/**] }
jobs:
  plan:
    if: github.event_name == 'pull_request'
    # configure-aws-credentials (plan role) -> terraform init -> terraform plan
  apply:
    if: github.ref == 'refs/heads/main'
    environment: production          # waits for your approval
    # configure-aws-credentials (apply role) -> terraform init -> terraform apply -auto-approve
```
The `ecr` stack itself stays manual: it holds the roles CI uses, so CI shouldn't change it.

### 4.4 Immutable image tags (exact versions, rollback by git revert)
Now the task definitions point at `:latest` and the deploy forces ECS to pull it again. That
works, but a task definition doesn't record which commit it runs, and every new batch task
silently picks up whatever `:latest` is.

Once Terraform runs in the pipeline, deploy by commit instead:
1. Build and push `:<commit>` only.
2. `terraform apply -var image_tag=<commit>` (`image_tag` already exists in
   `platform/variables.tf`): new task definition revisions, and ECS rolls the services.
3. Drop the `--force-new-deployment` step and set the ECR repository to
   `image_tag_mutability = "IMMUTABLE"`.

Code and infrastructure then deploy through one path, every revision names its commit, and a
rollback is reverting the commit.

### 4.5 Airflow is the part that can't be deployed automatically
Airflow lives on the laptop: DAG changes arrive with `git pull`, and `daily_compaction` only
runs while the laptop is on and Docker is up. That isn't deployable by CI. Options:

| Option | Automatic? | Cost | Notes |
|---|---|---|---|
| Keep Airflow on the laptop | No | $0 | Fine for learning; the backfills are manual anyway |
| **EventBridge Scheduler → ECS RunTask** for `daily_compaction` | Yes (Terraform) | ~$0 | `aws_scheduler_schedule` with `ecs_parameters` pointing at `crypto-batch` and the compaction command. Keep Airflow for the hand-triggered backfills |
| Airflow on a small EC2 instance | Yes, with a deploy step that syncs `airflow/dags/` | ~$15+/month | Same compose file; DAGs synced from git or S3 |
| MWAA (managed Airflow) | Yes: CI copies DAGs to its S3 bucket | Hundreds/month | The "real" managed answer; too expensive for this project |

The cheapest fully automatic setup is the second row: compaction moves to EventBridge
Scheduler (in Terraform, so it deploys with the rest), and Airflow stays only for backfills you
start yourself.

### 4.6 Know when a deploy (or the pipeline) breaks
The circuit breaker rolls back a deploy whose tasks keep crashing, but nobody is told.

- An SNS topic with your email, plus CloudWatch alarms on:
  - ECS `RunningTaskCount` < 1 for any service (Container Insights is off, so use an EventBridge
    rule on "ECS Deployment State Change" with `SERVICE_DEPLOYMENT_FAILED`, or turn on
    Container Insights for that metric);
  - consumer lag: run `crypto_tracker.health lag` on a schedule (EventBridge Scheduler → ECS)
    and publish it as a custom metric;
  - freshness: no new object under `trades/date=<today>/` for 10 minutes.
- Airflow: `on_failure_callback` sending an email or Slack message.

### 4.7 Smaller things
- **Kafka configuration changes don't deploy.** The instance's setup script runs only on first
  boot; changing `kafka-user-data.sh.tftpl` or `kafka_image` needs
  `terraform apply -replace=aws_instance.kafka` (data survives on its volume). Topic changes are
  `kafka-topics.sh` through the SSM tunnel.
- **Secrets**: none needed today. Deploying the Postgres archiver would put `PGPASSWORD` in
  Secrets Manager, referenced from the task definition's `secrets`, never in the image or Git.
- **Image vulnerabilities**: ECR scans on push; the deploy could fail on CRITICAL findings
  (`aws ecr describe-image-scan-findings`).
- **Dependency updates**: Dependabot for GitHub Actions and Docker base images keeps the
  pinned versions current, through PRs that CI checks.

### Checklist

| | Step | Makes automatic |
|---|---|---|
| ☐ | GitHub repo, push, merge `aws-deployment` into `main` | (needed for everything) |
| ☐ | Apply `ecr`, set the two GitHub variables, first image, apply `platform` | first deployment |
| ☐ | Branch protection + deploy waits for CI + pytest | safe code deploys |
| ☐ | Terraform state on S3 | prerequisite for the next row |
| ☐ | `terraform.yml` with plan/apply roles and a `production` environment | infrastructure deploys |
| ☐ | Deploy by commit tag through Terraform, immutable ECR tags | exact versions and rollbacks |
| ☐ | Daily compaction on EventBridge Scheduler | scheduled work without the laptop |
| ☐ | SNS + alarms, Airflow failure callback | knowing when something breaks |
