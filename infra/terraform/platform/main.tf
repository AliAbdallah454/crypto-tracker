# Everything that runs. Applied by the Deploy workflow after the ecr stack and the image build,
# with image_tag set to the image it just pushed (the services start from it).
#
#   Kafka        one EC2 instance, KRaft single node, data on its own EBS volume   (kafka.tf)
#   ECS          a Fargate cluster: one service per long-running process            (ecs.tf)
#                producer, candle-builder, candle-writer, trade-writer
#                plus a "batch" task definition that Airflow runs one-off tasks from
#   S3           the lake: bronze (trades, candles backfill, elon posts) and
#                silver (candles built from the stream)                           (s3.tf)
#   Airflow      runs on the laptop; gets a role that may only start batch tasks   (airflow.tf)
#
# Cost choices: the default VPC (no NAT gateway, no new networking), public IPs instead of
# NAT, no load balancers, Fargate Spot for the services, short log retention.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
  # The bucket comes from the bootstrap stack: terraform init -backend-config=bucket=<state_bucket>
  backend "s3" {
    key          = "platform.tfstate"
    region       = "us-east-1"
    use_lockfile = true
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = var.project, stack = "platform", managed-by = "terraform" }
  }
}

data "aws_caller_identity" "current" {}

data "aws_ecr_repository" "app" {
  name = var.ecr_repository_name
}

locals {
  account_id = data.aws_caller_identity.current.account_id
  image      = "${data.aws_ecr_repository.app.repository_url}:${var.image_tag}"
}
