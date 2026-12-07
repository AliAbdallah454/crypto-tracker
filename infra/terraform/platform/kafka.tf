# Kafka on one EC2 instance: a single KRaft node (broker and controller in one process) running
# in Docker. No high availability: if the instance stops, the stream stops until it's back, but
# what's already in Kafka survives on the EBS volume. For HA, use MSK or three brokers in three
# zones (replication factor 3, min.insync.replicas 2).
#
# No SSH: reach the instance with SSM Session Manager, e.g. to use Kafka from the laptop
# (see the kafka_tunnel_command output).

data "aws_ec2_instance_type" "kafka" {
  instance_type = var.kafka_instance_type
}

locals {
  kafka_arch = contains(data.aws_ec2_instance_type.kafka.supported_architectures, "arm64") ? "arm64" : "x86_64"
}

data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-${local.kafka_arch}"
}

resource "aws_iam_role" "kafka" {
  name = "${var.project}-kafka"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy_attachment" "kafka_ssm" {
  role       = aws_iam_role.kafka.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_instance_profile" "kafka" {
  name = "${var.project}-kafka"
  role = aws_iam_role.kafka.name
}

# Kafka's data lives on its own volume, so the instance can be replaced without losing topics.
resource "aws_ebs_volume" "kafka" {
  availability_zone = local.kafka_subnet.availability_zone
  size              = var.kafka_volume_size_gb
  type              = "gp3"
  encrypted         = true
  tags              = { Name = "${var.project}-kafka-data" }
}

resource "aws_instance" "kafka" {
  ami                         = data.aws_ssm_parameter.al2023.value
  instance_type               = var.kafka_instance_type
  subnet_id                   = local.kafka_subnet.id
  vpc_security_group_ids      = [aws_security_group.kafka.id]
  associate_public_ip_address = true # outbound only (Docker Hub, SSM); the security group blocks inbound
  iam_instance_profile        = aws_iam_instance_profile.kafka.name

  user_data = templatefile("${path.module}/kafka-user-data.sh.tftpl", {
    kafka_image = var.kafka_image
    # The volume shows up as an NVMe device whose serial is its id without the dash.
    volume_serial = replace(aws_ebs_volume.kafka.id, "-", "")
  })

  metadata_options {
    http_tokens = "required" # IMDSv2 only
  }

  root_block_device {
    volume_type = "gp3"
    encrypted   = true
  }

  tags = { Name = "${var.project}-kafka" }

  lifecycle {
    # A newer AMI shouldn't replace a running broker; replace it on purpose with -replace.
    ignore_changes = [ami]
  }
}

resource "aws_volume_attachment" "kafka" {
  device_name = "/dev/sdf"
  volume_id   = aws_ebs_volume.kafka.id
  instance_id = aws_instance.kafka.id
}
