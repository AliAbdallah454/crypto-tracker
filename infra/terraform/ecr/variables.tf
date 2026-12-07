variable "region" {
  type    = string
  default = "us-east-1"
}

variable "project" {
  type    = string
  default = "crypto"
}

variable "repository_name" {
  type    = string
  default = "crypto-tracker"
}

variable "github_repository" {
  type        = string
  description = "owner/name of the GitHub repository allowed to deploy, e.g. AliAbdallah454/crypto-tracker"
}

variable "create_github_oidc_provider" {
  type        = bool
  default     = false
  description = "An account can have only one GitHub OIDC provider. Yours already has one (reused); set true in a fresh account"
}

variable "ecs_cluster_name" {
  type        = string
  default     = "crypto"
  description = "The cluster the deploy role may update services in (the platform stack's `project`)"
}
