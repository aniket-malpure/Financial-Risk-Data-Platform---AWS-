# terraform/environments/dev/main.tf
# Dev environment — wires together all modules with dev-specific sizing

terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
  backend "s3" {
    bucket         = "financial-risk-platform-tfstate-dev"
    key            = "dev/terraform.tfstate"
    region         = "us-east-1"
    dynamodb_table = "terraform-lock-dev"
    encrypt        = true
  }
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Environment = "dev"
      Project     = "financial-risk-data-platform"
      ManagedBy   = "terraform"
    }
  }
}

# ─── VPC ───────────────────────────────────────────────────────────────────────
module "vpc" {
  source = "../../modules/vpc"

  env              = "dev"
  vpc_cidr         = "10.10.0.0/16"
  public_subnets   = ["10.10.1.0/24", "10.10.2.0/24"]
  private_subnets  = ["10.10.10.0/24", "10.10.11.0/24"]
  availability_zones = ["us-east-1a", "us-east-1b"]
}

# ─── IAM ───────────────────────────────────────────────────────────────────────
module "iam" {
  source = "../../modules/iam"

  env                     = "dev"
  redshift_s3_bucket_arns = ["arn:aws:s3:::financial-risk-raw-dev", "arn:aws:s3:::financial-risk-raw-dev/*"]
  dms_target_bucket_arn   = "arn:aws:s3:::financial-risk-raw-dev"
}

# ─── Redshift Serverless ───────────────────────────────────────────────────────
module "redshift" {
  source = "../../modules/redshift"

  env                = "dev"
  namespace_name     = "risk-platform-dev"
  workgroup_name     = "risk-platform-dev"
  base_capacity      = 8              # 8 RPUs — scale up in prod
  database_name      = "risk_db"
  admin_username     = var.redshift_admin_user
  admin_password     = var.redshift_admin_password
  subnet_ids         = module.vpc.private_subnet_ids
  security_group_ids = [module.vpc.redshift_sg_id]
  iam_role_arns      = [module.iam.redshift_role_arn]
}

# ─── AWS DMS ───────────────────────────────────────────────────────────────────
module "dms" {
  source = "../../modules/dms"

  env                    = "dev"
  replication_instance_class = "dms.t3.medium"    # t3.large in prod
  allocated_storage      = 50
  vpc_id                 = module.vpc.vpc_id
  subnet_ids             = module.vpc.private_subnet_ids
  source_endpoint_type   = "postgres"
  source_db_host         = var.source_pg_host
  source_db_port         = 5432
  source_db_name         = var.source_pg_dbname
  source_db_username     = var.source_pg_user
  source_db_password     = var.source_pg_password
  target_s3_bucket       = "financial-risk-raw-dev"
  target_s3_prefix       = "dms/cdc"
  dms_role_arn           = module.iam.dms_role_arn
}

# ─── ECS Cluster (Airflow + DataHub) ──────────────────────────────────────────
module "ecs" {
  source = "../../modules/ecs"

  env                = "dev"
  cluster_name       = "financial-risk-platform-dev"
  vpc_id             = module.vpc.vpc_id
  private_subnet_ids = module.vpc.private_subnet_ids
  public_subnet_ids  = module.vpc.public_subnet_ids

  airflow_image_uri  = "${var.ecr_registry}/airflow-risk:dev"
  datahub_image_uri  = "${var.ecr_registry}/datahub-risk:dev"

  airflow_cpu        = 1024
  airflow_memory     = 2048
  datahub_cpu        = 512
  datahub_memory     = 1024

  execution_role_arn = module.iam.ecs_execution_role_arn
  task_role_arn      = module.iam.ecs_task_role_arn

  redshift_endpoint  = module.redshift.workgroup_endpoint
  s3_raw_bucket      = "financial-risk-raw-dev"
}
