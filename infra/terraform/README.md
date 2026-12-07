# Deploying

| Stack | Applied by | What |
|---|---|---|
| `bootstrap/` | **You**, by hand, once | State bucket, GitHub's plan and apply roles |
| `ecr/` | Deploy workflow | Image repository |
| `platform/` | Deploy workflow | Kafka (EC2), ECS services, S3 lake, IAM, logs |

## First time

```bash
cd infra/terraform/bootstrap
cp terraform.tfvars.example terraform.tfvars          # github_repository = owner/name
terraform init && terraform apply
terraform output -raw github_variables_command | sh   # GitHub repo variables
```

On GitHub: Settings → Environments → `production`, deployment branches: `main` only.
Add yourself as a required reviewer if every apply should wait for your approval.

Then push or merge to `main`. The Deploy workflow applies `ecr`, builds the image and applies `platform`.

## After that

- **Change anything:** edit the code or the `.tf` files and merge to `main`. A pull request only plans.
- **Look at a stack from the laptop:**
  `terraform -chdir=platform init -backend-config=bucket=<state_bucket>`, then `output` or `plan -var image_tag=$(../../.github/scripts/image-tag.sh)`.
- **Delete everything:** run `gh workflow disable Deploy`, then destroy `platform`, `ecr` and `bootstrap`, in that order. Both the lake bucket and the state bucket refuse to be deleted while they hold files.

## Design trade-offs (to fix later)

- **The bootstrap state is on this laptop.** If the file is lost, the roles and bucket must be imported again. *Fix:* move it into the state bucket (`backend "s3"`, `-migrate-state`).
- **The apply role is broad** (`PowerUserAccess` plus IAM on `crypto-*`). *Fix:* limit it to the services the stacks use.
- **Nothing stops an apply from the laptop.** Your SSO admin can change what CI owns. *Fix:* a read-only role for people, or a rule that only the apply role may change tagged resources.
- **A deploy doesn't wait for CI.** Both run on the same push. *Fix:* protect `main` (pull request + passing checks), or start Deploy only after CI succeeds.
- **The plans are public** (public repo): account ID, bucket names, IPs. Nothing here is secret. *Fix:* mark anything secret `sensitive`, or make the repo private.
- **One Kafka broker, no high availability.** If the instance stops, the stream stops. *Fix:* MSK, or 3 brokers in 3 zones.
- **Kafka's startup script only runs on first boot.** A change to it needs the instance replaced. *Fix:* a launch template plus an Auto Scaling group of 1, so an update replaces the instance.
- **Airflow runs on the laptop.** Compaction only runs while it's on, and it stops when SSO expires. *Fix:* EventBridge Scheduler for compaction.
- **No alerts.** A failed or rolled-back deploy, or a stopped service, is only visible on GitHub and in ECS. *Fix:* CloudWatch alarms and SNS email.
- **Manual changes don't last.** Pausing a service by hand is undone by the next deploy. *Fix:* a `paused` variable in the platform stack.
