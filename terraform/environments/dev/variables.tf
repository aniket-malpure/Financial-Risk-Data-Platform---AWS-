# terraform/environments/dev/variables.tf

variable "aws_region" {
  description = "AWS region to deploy resources"
  type        = string
  default     = "us-east-1"
}

variable "redshift_admin_user" {
  description = "Redshift Serverless admin username"
  type        = string
  sensitive   = true
}

variable "redshift_admin_password" {
  description = "Redshift Serverless admin password"
  type        = string
  sensitive   = true
}

variable "source_pg_host" {
  description = "Source PostgreSQL host for DMS replication"
  type        = string
  sensitive   = true
}

variable "source_pg_dbname" {
  description = "Source PostgreSQL database name"
  type        = string
}

variable "source_pg_user" {
  description = "Source PostgreSQL username for DMS"
  type        = string
  sensitive   = true
}

variable "source_pg_password" {
  description = "Source PostgreSQL password for DMS"
  type        = string
  sensitive   = true
}

variable "ecr_registry" {
  description = "ECR registry URI (account_id.dkr.ecr.region.amazonaws.com)"
  type        = string
}
