# No new VPC: everything goes into the account's default VPC, whose subnets are public. Tasks and
# the Kafka instance get public IPs to reach the internet (Binance, ECR, S3), which avoids a NAT
# gateway (~$32/month). Nothing accepts connections from the internet: the security groups only
# let the ECS tasks talk to Kafka.

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

data "aws_subnet" "default" {
  for_each = toset(data.aws_subnets.default.ids)
  id       = each.value
}

data "aws_ec2_instance_type_offerings" "kafka" {
  location_type = "availability-zone"
  filter {
    name   = "instance-type"
    values = [var.kafka_instance_type]
  }
}

locals {
  task_subnet_ids = sort([for s in data.aws_subnet.default : s.id if !contains(var.fargate_excluded_az_ids, s.availability_zone_id)])
  # The first subnet whose zone offers the Kafka instance type (not every zone has every type).
  kafka_subnet = [for id in sort(keys(data.aws_subnet.default)) : data.aws_subnet.default[id]
  if contains(data.aws_ec2_instance_type_offerings.kafka.locations, data.aws_subnet.default[id].availability_zone)][0]
}

resource "aws_security_group" "tasks" {
  name        = "${var.project}-ecs-tasks"
  description = "ECS tasks: no inbound traffic, any outbound"
  vpc_id      = data.aws_vpc.default.id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "kafka" {
  name        = "${var.project}-kafka"
  description = "Kafka broker: port 9092 from the ECS tasks only"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    description     = "Kafka clients (the ECS tasks)"
    from_port       = 9092
    to_port         = 9092
    protocol        = "tcp"
    security_groups = [aws_security_group.tasks.id]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}
