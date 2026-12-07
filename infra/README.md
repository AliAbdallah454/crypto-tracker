# Infrastructure: the pipeline on AWS

Everything that has to run all the time runs on AWS. Airflow stays on the laptop and starts
AWS tasks for what runs once or once a day.

```
                        default VPC (no NAT gateway, no load balancer)
 Binance ──websocket──▶ ┌──────────────────────── ECS cluster "crypto" (Fargate Spot) ────────────────────┐
                        │ producer ──▶ Kafka (EC2, t4g.small, KRaft single node, EBS data volume)         │
                        │                │ trades                         │ candles.1m                    │
                        │                ├──▶ candle-builder ─────────────┘                               │
                        │                │                                 └──▶ candle-writer ──▶ S3 candles_live/  silver
                        │                └──▶ trade-writer ──────────────────────────────────▶ S3 trades/        bronze
                        │ one-off tasks from Airflow (laptop):                                             │
                        │   backfill_candles ─────────────────────────────────────────────▶ S3 candles/       bronze
                        │   backfill_elon_posts ──────────────────────────────────────────▶ S3 elon_posts/    bronze
                        │   daily_compaction (00:15 UTC) ─▶ merges yesterday's files in trades/ and candles_live/
                        └──────────────────────────────────────────────────────────────────────────────────┘
```

- **One image, many commands.** `Dockerfile` (repo root) holds the whole project. Each ECS
  service and each Airflow task runs it with its own `python -m crypto_tracker.…`.
- **One ECS service per consumer group.** `candle-builder`, `candle-writer` and `trade-writer`
  are each a consumer group; raise a service's `desired_count` to add members (up to the 6
  partitions of a topic). The `producer` service is deployed stop-then-start, so two producers
  never publish the same trades.
- **The lake** is one S3 bucket with the same layout as `data/` locally; the code picks it from
  `$LAKE_ROOT` (`src/crypto_tracker/storage.py`).

## Three Terraform stacks

| Stack | What | Applied by |
|---|---|---|
| `terraform/bootstrap` | S3 bucket for the other stacks' state; the two roles GitHub Actions signs in as (OIDC, no keys): **plan** (read-only; pull requests and main) and **apply** (the `production` environment only) | **You, by hand**, once and whenever those roles change |
| `terraform/ecr` | ECR repository (immutable tags) | The Deploy workflow |
| `terraform/platform` | S3 lake, Kafka on EC2, ECS cluster/services/batch task definition, IAM, logs, Airflow's role | The Deploy workflow |

GitHub can't create the role it signs in with, and must not be able to change its own
permissions, so the roles live in the one stack it can't apply. The apply role can do anything
except IAM (`PowerUserAccess`), plus IAM on roles named `crypto-*`, never on the GitHub roles.

## How a change ships (`.github/workflows/deploy.yml`)

```
pull request ─▶ CI (lint, image build, terraform validate)
             └▶ Deploy: plan ecr + platform with the plan role → plans on the run's summary page
merge to main ─▶ Deploy: plan, then in the "production" environment:
                   apply ecr → build + push the image (skipped if this code's image exists)
                   → apply platform with image_tag=<that image> → check every service runs it
```

The image tag is a hash of the files that go into the image (`.github/scripts/image-tag.sh`),
not the commit: a merge that only changes Terraform or docs keeps the running image, and
reverting a commit brings its image back without a build. To roll back, revert and merge.

## First deployment

```bash
# 1. Bootstrap (by hand): state bucket and GitHub's roles
cd infra/terraform/bootstrap
cp terraform.tfvars.example terraform.tfvars        # github_repository = owner/name
terraform init && terraform apply
terraform output -raw github_variables_command | sh  # sets the repo's AWS_* / TF_STATE_BUCKET variables

# 2. Only if the ecr stack was ever applied from this laptop (a terraform.tfstate in ecr/):
#    move its state into the bucket, so the workflow takes over what already exists.
cd ../ecr
terraform init -migrate-state -backend-config=bucket=$(terraform -chdir=../bootstrap output -raw state_bucket)
rm terraform.tfstate terraform.tfstate.backup

# 3. GitHub: Settings > Environments > New environment "production"
#    (optional, recommended) Required reviewers: you, so every apply waits for your approval
#    Deployment branches: main only
#    Settings > Rules: protect main (pull request + passing checks)

# 4. Merge to main (or run the Deploy workflow by hand): it creates the rest
```

Then Airflow on the laptop (`airflow/README.md`).

To look at a stack from the laptop (state is in S3; the bucket name is bootstrap's `state_bucket`):
```bash
terraform -chdir=infra/terraform/platform init -backend-config=bucket=crypto-tfstate-<account>-us-east-1
terraform -chdir=infra/terraform/platform output
```
Plan from the laptop with `-var image_tag=$(.github/scripts/image-tag.sh)`; leave applies to the
workflow, so what runs is always what's on main.

## Day to day

```bash
aws logs tail /ecs/crypto --follow --log-stream-name-prefix producer      # a service's logs
aws ecs update-service --cluster crypto --service trade-writer --desired-count 2   # one more group member

# Kafka from the laptop: forward localhost:9094 through SSM (needs the Session Manager plugin)
$(terraform -chdir=infra/terraform/platform output -raw kafka_tunnel_command)
docker run --rm --network host apache/kafka:4.0.0 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9094 --describe --all-groups

# Query the lake from the laptop
LAKE_ROOT=s3://$(terraform -chdir=infra/terraform/platform output -raw lake_bucket) uv run python -c "
from crypto_tracker import storage
con = storage.connect()
print(con.sql(\"FROM read_parquet('$LAKE_ROOT/trades/**/*.parquet', hive_partitioning = true) SELECT date, count(*) GROUP BY date ORDER BY date\"))"
```

## Cost (us-east-1, roughly, per month)

| | |
|---|---|
| Kafka: t4g.small, 38 GB gp3, public IPv4 | ~$19 |
| 4 services on Fargate Spot (0.25 vCPU, 0.5 to 1 GB each) | ~$12 |
| Public IPv4 of the 4 tasks ($3.65 each) | ~$15 |
| Batch tasks (minutes a day), S3, CloudWatch Logs, ECR | ~$3 |
| **Total** | **~$50** |

To pause it without deleting anything:
```bash
for s in producer candle-builder candle-writer trade-writer; do aws ecs update-service --cluster crypto --service $s --desired-count 0; done
aws ec2 stop-instances --instance-ids $(terraform -chdir=infra/terraform/platform output -raw kafka_instance_id)
```
(only the EBS volumes and S3 are billed while stopped; the next deploy starts the services again).
`terraform destroy` (from the laptop) removes it all; the
lake bucket is kept unless `lake_force_destroy = true`.

## Decisions

- **Kafka on one EC2 instance, not MSK.** A fraction of MSK's price. What it costs: no high
  availability. If the instance stops, the stream stops until it's back; what's already in Kafka
  survives on its EBS volume, and the candles of the gap come back with the backfill. The HA
  version is MSK, or three brokers in three zones with replication factor 3 and
  `min.insync.replicas=2`.
- **Default VPC, public IPs, no NAT gateway.** A NAT gateway costs ~$32/month before any
  traffic. Nothing accepts inbound connections: the only open port is Kafka's 9092, and only to
  the tasks' security group. No SSH either: the instance is reached through SSM.
- **Fargate Spot for the services.** About 70% cheaper. AWS may reclaim a task with two
  minutes' notice; it gets SIGTERM, flushes its batch and commits, and ECS starts a new one.
- **Terraform applies the image.** Each deploy sets `image_tag`, so the task definitions always
  name the exact image they run, and the state in S3 records which one.
- **Airflow assumes a narrow role** that may only run tasks from the batch task definition, read
  their logs and upload to `raw/`, rather than using admin credentials.
