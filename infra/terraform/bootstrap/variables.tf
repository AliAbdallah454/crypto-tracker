variable "region" {
  type    = string
  default = "us-east-1"
}

variable "project" {
  type        = string
  default     = "crypto"
  description = "The other stacks' prefix: the apply role may manage IAM roles named <project>-*"
}

variable "github_repository" {
  type        = string
  description = "owner/name of the GitHub repository allowed to plan and deploy, e.g. AliAbdallah454/crypto-tracker"
}

variable "create_github_oidc_provider" {
  type        = bool
  default     = false
  description = "An account can have only one GitHub OIDC provider. Yours already has one (reused); set true in a fresh account"
}
