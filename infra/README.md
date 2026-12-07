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

## Two Terraform stacks

| Stack | What | Why separate |
|---|---|---|
| `terraform/ecr` | ECR repository; IAM role GitHub Actions assumes (OIDC, no keys) to push images and roll the services | Must exist before an image can be pushed, and the image must exist before the services can start |
| `terraform/platform` | S3 lake, Kafka on EC2, ECS cluster/services/batch task definition, IAM, logs, Airflow's role | Everything that runs |

State is local (`terraform.tfstate` in each folder, git-ignored). Next step when more than one
person or CI applies: an S3 backend (`backend "s3" { use_lockfile = true }`).

## First deployment

```bash
# 1. ECR and the deploy role
cd infra/terraform/ecr
cp terraform.tfvars.example terraform.tfvars        # set github_repository
terraform init && terraform apply

# 2. GitHub: Settings > Secrets and variables > Actions > Variables
#      AWS_REGION = us-east-1
#      AWS_DEPLOY_ROLE_ARN = $(terraform output -raw github_deploy_role_arn)
#    then push to main (or run the Deploy workflow by hand): it builds and pushes the image.
#    Without GitHub, push it from the laptop:
REPO=$(terraform output -raw repository_url)
aws ecr get-login-password | docker login --username AWS --password-stdin ${REPO%%/*}
docker build --platform linux/amd64 -t $REPO:latest ../../.. && docker push $REPO:latest

# 3. Everything else
cd ../platform
terraform init && terraform apply

# 4. Airflow on the laptop (airflow/README.md): profile, aws.env, docker compose up
```

After that, a push to main that changes the code redeploys the services (`.github/workflows/deploy.yml`).

## Day to day

```bash
cd infra/terraform/platform
aws logs tail /ecs/crypto --follow --log-stream-name-prefix producer      # a service's logs
aws ecs update-service --cluster crypto --service trade-writer --desired-count 2   # one more group member

# Kafka from the laptop: forward localhost:9094 through SSM (needs the Session Manager plugin)
$(terraform output -raw kafka_tunnel_command)
docker run --rm --network host apache/kafka:4.0.0 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9094 --describe --all-groups

# Query the lake from the laptop
LAKE_ROOT=s3://$(terraform output -raw lake_bucket) uv run python -c "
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
aws ec2 stop-instances --instance-ids $(terraform output -raw kafka_instance_id)
```
(only the EBS volumes and S3 are billed while stopped). `terraform destroy` removes it all; the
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
- **`:latest` plus a commit tag.** The task definitions use `:latest`, so a deploy is only "push
  and force a new deployment", with no Terraform run. Each image is also tagged with its commit;
  set `image_tag` to a commit to pin or roll back.
- **Airflow assumes a narrow role** that may only run tasks from the batch task definition, read
  their logs and upload to `raw/`, rather than using admin credentials.
