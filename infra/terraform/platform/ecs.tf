# One Fargate cluster. Every task runs the same image (the project) with its own command:
#   services  long-running consumers and the producer; ECS keeps one copy of each running and
#             restarts it if it stops. Each consumer service is one Kafka consumer group: raise
#             its desired_count to add members (up to the topic's 6 partitions).
#   batch     a task definition, not a service: Airflow runs one-off tasks from it (backfills,
#             daily compaction) with their own command.

resource "aws_ecs_cluster" "main" {
  name = var.project
  setting {
    name  = "containerInsights"
    value = "disabled" # extra CloudWatch metrics cost money; the logs are enough here
  }
}

resource "aws_ecs_cluster_capacity_providers" "main" {
  cluster_name       = aws_ecs_cluster.main.name
  capacity_providers = ["FARGATE", "FARGATE_SPOT"]
}

resource "aws_cloudwatch_log_group" "ecs" {
  name              = "/ecs/${var.project}"
  retention_in_days = var.log_retention_days
}

locals {
  environment = [
    { name = "KAFKA_BOOTSTRAP", value = "${aws_instance.kafka.private_ip}:9092" },
    { name = "LAKE_ROOT", value = "s3://${aws_s3_bucket.lake.bucket}" },
    { name = "AWS_REGION", value = var.region },
  ]

  services = {
    producer = {
      command = ["python", "-m", "crypto_tracker.ingestion.producer", "--top", tostring(var.producer_top_coins)]
      cpu     = 256
      memory  = 512
      # Stop the old copy before starting the new one: two producers would publish every trade twice.
      min_healthy_percent = 0
      max_percent         = 100
    }
    candle-builder = {
      command             = ["python", "-m", "crypto_tracker.processing.candles", "--name", "candle-builder"]
      cpu                 = 256
      memory              = 512
      min_healthy_percent = 100
      max_percent         = 200
    }
    candle-writer = {
      command             = ["python", "-m", "crypto_tracker.processing.candle_writer", "--name", "candle-writer"]
      cpu                 = 256
      memory              = 1024
      min_healthy_percent = 100
      max_percent         = 200
    }
    trade-writer = {
      command             = ["python", "-m", "crypto_tracker.processing.trade_writer", "--name", "trade-writer"]
      cpu                 = 256
      memory              = 1024
      min_healthy_percent = 100
      max_percent         = 200
    }
  }
}

resource "aws_ecs_task_definition" "service" {
  for_each = local.services

  family                   = "${var.project}-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = each.value.cpu
  memory                   = each.value.memory
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }

  container_definitions = jsonencode([{
    name        = "app"
    image       = local.image
    essential   = true
    command     = each.value.command
    environment = local.environment
    stopTimeout = 60 # seconds between SIGTERM and SIGKILL: time to flush and commit offsets
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.ecs.name
        awslogs-region        = var.region
        awslogs-stream-prefix = each.key
      }
    }
  }])
}

resource "aws_ecs_service" "service" {
  for_each = local.services

  name            = each.key
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.service[each.key].arn
  desired_count   = 1

  capacity_provider_strategy {
    capacity_provider = var.use_fargate_spot ? "FARGATE_SPOT" : "FARGATE"
    weight            = 1
  }

  network_configuration {
    subnets          = local.task_subnet_ids
    security_groups  = [aws_security_group.tasks.id]
    assign_public_ip = true # no NAT gateway: a public IP is how the task reaches the internet
  }

  deployment_minimum_healthy_percent = each.value.min_healthy_percent
  deployment_maximum_percent         = each.value.max_percent

  deployment_circuit_breaker {
    enable   = true
    rollback = true # a new image that keeps crashing is rolled back automatically
  }

  propagate_tags = "SERVICE"

  depends_on = [aws_ecs_cluster_capacity_providers.main]
}

# One-off tasks started by Airflow, which overrides the command. Bigger than the services:
# compacting a day of trades sorts millions of rows.
resource "aws_ecs_task_definition" "batch" {
  family                   = "${var.project}-batch"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 1024
  memory                   = 4096
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }

  container_definitions = jsonencode([{
    name        = "app"
    image       = local.image
    essential   = true
    command     = ["python", "-m", "crypto_tracker.lake"]
    environment = local.environment
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.ecs.name
        awslogs-region        = var.region
        awslogs-stream-prefix = "batch"
      }
    }
  }])
}
