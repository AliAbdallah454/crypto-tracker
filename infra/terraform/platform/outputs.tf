output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "kafka_private_ip" {
  value = aws_instance.kafka.private_ip
}

output "kafka_instance_id" {
  value = aws_instance.kafka.id
}

output "kafka_tunnel_command" {
  description = "Forwards localhost:9094 on the laptop to Kafka (needs the Session Manager plugin for the AWS CLI)"
  value       = "aws ssm start-session --region ${var.region} --target ${aws_instance.kafka.id} --document-name AWS-StartPortForwardingSession --parameters portNumber=9094,localPortNumber=9094"
}

output "ecs_cluster" {
  value = aws_ecs_cluster.main.name
}

output "airflow_role_arn" {
  value = aws_iam_role.airflow.arn
}

output "airflow_env" {
  description = "terraform output -raw airflow_env > ../../../airflow/aws.env"
  value       = <<-EOT
    AWS_DEFAULT_REGION=${var.region}
    LAKE_BUCKET=${aws_s3_bucket.lake.bucket}
    ECS_CLUSTER=${aws_ecs_cluster.main.name}
    ECS_BATCH_TASK_DEFINITION=${aws_ecs_task_definition.batch.family}
    ECS_SUBNETS=${join(",", local.task_subnet_ids)}
    ECS_SECURITY_GROUP=${aws_security_group.tasks.id}
    ECS_LOG_GROUP=${aws_cloudwatch_log_group.ecs.name}
  EOT
}
