variable "region" {
  type    = string
  default = "us-east-1"
}

variable "project" {
  type        = string
  default     = "crypto"
  description = "Prefix for every resource; also the ECS cluster's name"
}

variable "ecr_repository_name" {
  type    = string
  default = "crypto-tracker"
}

variable "image_tag" {
  type        = string
  description = "The image to run; the Deploy workflow passes the tag it just pushed (.github/scripts/image-tag.sh)"
}

variable "kafka_instance_type" {
  type    = string
  default = "t4g.small" # 2 GB, Graviton; plenty for one broker at this volume
}

variable "kafka_image" {
  type    = string
  default = "apache/kafka:4.0.0" # same as docker-compose.yml
}

variable "kafka_volume_size_gb" {
  type    = number
  default = 30 # 7 days of trades at the topic's retention, with room to spare
}

variable "producer_top_coins" {
  type    = number
  default = 10
}

variable "use_fargate_spot" {
  type        = bool
  default     = true
  description = "Run the services on Fargate Spot (~70% cheaper). AWS may stop a task with 2 minutes' notice; ECS starts a new one"
}

variable "fargate_excluded_az_ids" {
  type        = list(string)
  default     = ["use1-az3"]
  description = "Availability zones (by ID) where Fargate isn't offered; their default subnets are skipped"
}

variable "log_retention_days" {
  type    = number
  default = 14
}

variable "lake_force_destroy" {
  type        = bool
  default     = false
  description = "Let `terraform destroy` delete the lake bucket even though it holds data"
}
