output "state_bucket" {
  value = aws_s3_bucket.state.bucket
}

output "github_plan_role_arn" {
  value = aws_iam_role.github_plan.arn
}

output "github_apply_role_arn" {
  value = aws_iam_role.github_apply.arn
}

output "github_variables_command" {
  description = "Sets the repository variables the Deploy workflow reads: run it once after applying"
  value       = <<-EOT
    gh variable set AWS_REGION         --repo ${var.github_repository} --body ${var.region}
    gh variable set TF_STATE_BUCKET    --repo ${var.github_repository} --body ${aws_s3_bucket.state.bucket}
    gh variable set AWS_PLAN_ROLE_ARN  --repo ${var.github_repository} --body ${aws_iam_role.github_plan.arn}
    gh variable set AWS_APPLY_ROLE_ARN --repo ${var.github_repository} --body ${aws_iam_role.github_apply.arn}
  EOT
}
