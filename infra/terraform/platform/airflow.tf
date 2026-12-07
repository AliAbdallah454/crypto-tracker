# Airflow runs on the laptop and starts work on AWS. Instead of using your own (admin)
# credentials, it assumes this role, which may only:
#   - start one-off tasks from the batch task definition, follow them and read their logs
#   - upload files to raw/ in the lake (the posts CSVs)
#
# Use it from a profile in ~/.aws/config (the README has the snippet):
#   [profile crypto-airflow]
#   role_arn       = <airflow_role_arn output>
#   source_profile = default

resource "aws_iam_role" "airflow" {
  name = "${var.project}-airflow"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { AWS = "arn:aws:iam::${local.account_id}:root" } # IAM identities of this account that are allowed sts:AssumeRole
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "airflow" {
  name = "run-batch-tasks"
  role = aws_iam_role.airflow.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "RunBatchTasks"
        Effect    = "Allow"
        Action    = "ecs:RunTask"
        Resource  = "arn:aws:ecs:${var.region}:${local.account_id}:task-definition/${aws_ecs_task_definition.batch.family}:*"
        Condition = { ArnEquals = { "ecs:cluster" = aws_ecs_cluster.main.arn } }
      },
      {
        Sid      = "FollowTasks"
        Effect   = "Allow"
        Action   = ["ecs:DescribeTasks", "ecs:StopTask"]
        Resource = "arn:aws:ecs:${var.region}:${local.account_id}:task/${aws_ecs_cluster.main.name}/*"
      },
      {
        Sid      = "DescribeTaskDefinitions"
        Effect   = "Allow"
        Action   = "ecs:DescribeTaskDefinition"
        Resource = "*"
      },
      {
        Sid       = "HandTasksTheirRoles"
        Effect    = "Allow"
        Action    = "iam:PassRole"
        Resource  = [aws_iam_role.task.arn, aws_iam_role.task_execution.arn]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      },
      {
        Sid      = "ReadTaskLogs"
        Effect   = "Allow"
        Action   = ["logs:GetLogEvents", "logs:DescribeLogStreams", "logs:FilterLogEvents"]
        Resource = ["${aws_cloudwatch_log_group.ecs.arn}", "${aws_cloudwatch_log_group.ecs.arn}:*"]
      },
      {
        Sid      = "UploadRawFiles"
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:GetObject", "s3:AbortMultipartUpload"]
        Resource = "${aws_s3_bucket.lake.arn}/raw/*"
      },
    ]
  })
}
