# The only stack applied by hand. It holds what GitHub Actions needs before it can run Terraform
# itself: a bucket for the other stacks' state, and the roles GitHub signs in as. GitHub can't
# create the role it signs in with, and must not be able to change its own permissions, so
# these stay here. Everything else (the ecr and platform stacks) is applied by the Deploy workflow.
#
# Its own state is local (terraform.tfstate here, git-ignored): it changes rarely, and everything
# in it can be imported again if the file is lost.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = var.project, stack = "bootstrap", managed-by = "terraform" }
  }
}

data "aws_caller_identity" "current" {}

locals {
  account_id       = data.aws_caller_identity.current.account_id
  github_owner     = split("/", var.github_repository)[0]
  github_repo_name = split("/", var.github_repository)[1]
  github_oidc_arn  = var.create_github_oidc_provider ? aws_iam_openid_connect_provider.github[0].arn : data.aws_iam_openid_connect_provider.github[0].arn

  # The OIDC "sub" claim of a workflow run, e.g. repo:owner/name:ref:refs/heads/main. Newer
  # repositories get "immutable" subjects with the owner's and repository's numeric ids
  # (repo:owner@123/name@456:...), so a deleted and recreated repository can't reuse a role.
  # GitHub names can't contain @, so the wildcard only matches those ids.
  github_subjects = {
    for k, suffix in {
      pull_request = "pull_request"
      main         = "ref:refs/heads/main"
      production   = "environment:production"
    } : k => ["repo:${var.github_repository}:${suffix}", "repo:${local.github_owner}@*/${local.github_repo_name}@*:${suffix}"]
  }
}

# --- Terraform state -------------------------------------------------------------------------

resource "aws_s3_bucket" "state" {
  bucket = "${var.project}-tfstate-${local.account_id}-${var.region}"
  lifecycle {
    prevent_destroy = true # losing it means Terraform forgets everything it built
  }
}

resource "aws_s3_bucket_versioning" "state" {
  bucket = aws_s3_bucket.state.id
  versioning_configuration {
    status = "Enabled" # every state change is kept, so a bad apply can be traced and undone
  }
}

resource "aws_s3_bucket_public_access_block" "state" {
  bucket                  = aws_s3_bucket.state.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    id     = "old-state-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days = 90
    }
  }
}

# --- GitHub Actions --------------------------------------------------------------------------
# GitHub proves who it is with a short-lived OIDC token, so no AWS keys are stored in the repo.

resource "aws_iam_openid_connect_provider" "github" {
  count          = var.create_github_oidc_provider ? 1 : 0
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

data "aws_iam_openid_connect_provider" "github" {
  count = var.create_github_oidc_provider ? 0 : 1
  url   = "https://token.actions.githubusercontent.com"
}

# Plan: pull requests and main may look at everything, change nothing.
resource "aws_iam_role" "github_plan" {
  name = "${var.project}-github-plan"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = local.github_oidc_arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = { "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com" }
        StringLike   = { "token.actions.githubusercontent.com:sub" = concat(local.github_subjects.pull_request, local.github_subjects.main) }
      }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "github_plan" {
  role       = aws_iam_role.github_plan.name
  policy_arn = "arn:aws:iam::aws:policy/ReadOnlyAccess" # plans run with -lock=false, so state is only read
}

# Apply: only jobs in the GitHub "production" environment, which only main may deploy to.
resource "aws_iam_role" "github_apply" {
  name                 = "${var.project}-github-apply"
  max_session_duration = 7200 # a first apply (Kafka instance, image build) can take a while
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = local.github_oidc_arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = { "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com" }
        StringLike   = { "token.actions.githubusercontent.com:sub" = local.github_subjects.production }
      }
    }]
  })
}

# Everything except IAM (EC2, ECS, S3, ECR, logs, the state bucket) ...
resource "aws_iam_role_policy_attachment" "github_apply" {
  role       = aws_iam_role.github_apply.name
  policy_arn = "arn:aws:iam::aws:policy/PowerUserAccess"
}

# ... plus IAM for the project's own roles only, never for the GitHub roles themselves.
resource "aws_iam_role_policy" "github_apply_iam" {
  name = "project-iam"
  role = aws_iam_role.github_apply.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadIam"
        Effect   = "Allow"
        Action   = ["iam:Get*", "iam:List*"]
        Resource = "*"
      },
      {
        Sid    = "ManageProjectRoles"
        Effect = "Allow"
        Action = [
          "iam:CreateRole", "iam:DeleteRole", "iam:UpdateRole", "iam:UpdateAssumeRolePolicy",
          "iam:TagRole", "iam:UntagRole", "iam:PutRolePolicy", "iam:DeleteRolePolicy",
          "iam:AttachRolePolicy", "iam:DetachRolePolicy", "iam:PassRole",
          "iam:CreateInstanceProfile", "iam:DeleteInstanceProfile", "iam:TagInstanceProfile",
          "iam:AddRoleToInstanceProfile", "iam:RemoveRoleFromInstanceProfile",
        ]
        Resource = [
          "arn:aws:iam::${local.account_id}:role/${var.project}-*",
          "arn:aws:iam::${local.account_id}:instance-profile/${var.project}-*",
        ]
      },
      {
        Sid       = "NotTheGitHubRoles"
        Effect    = "Deny"
        NotAction = ["iam:Get*", "iam:List*"]
        Resource  = [aws_iam_role.github_plan.arn, "arn:aws:iam::${local.account_id}:role/${var.project}-github-apply"]
      },
    ]
  })
}
