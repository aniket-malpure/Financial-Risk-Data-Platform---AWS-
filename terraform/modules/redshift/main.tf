# terraform/modules/redshift/main.tf
# Provisions Redshift Serverless namespace + workgroup

resource "aws_redshiftserverless_namespace" "this" {
  namespace_name      = var.namespace_name
  admin_username      = var.admin_username
  admin_user_password = var.admin_password
  db_name             = var.database_name
  iam_roles           = var.iam_role_arns

  tags = {
    Name        = var.namespace_name
    Environment = var.env
  }
}

resource "aws_redshiftserverless_workgroup" "this" {
  namespace_name = aws_redshiftserverless_namespace.this.namespace_name
  workgroup_name = var.workgroup_name
  base_capacity  = var.base_capacity     # RPUs — 8 dev / 32 prod

  subnet_ids         = var.subnet_ids
  security_group_ids = var.security_group_ids

  # Spectrum requires enhanced VPC routing for S3 access
  enhanced_vpc_routing = true

  config_parameter {
    parameter_key   = "enable_user_activity_logging"
    parameter_value = "true"
  }

  config_parameter {
    parameter_key   = "max_concurrency_scaling_clusters"
    parameter_value = "1"
  }

  tags = {
    Name        = var.workgroup_name
    Environment = var.env
  }
}

# External schema for Redshift Spectrum over S3
resource "aws_redshift_parameter_group" "spectrum_access" {
  name   = "risk-platform-spectrum-${var.env}"
  family = "redshift-serverless"
}

output "namespace_id" {
  value = aws_redshiftserverless_namespace.this.id
}

output "workgroup_endpoint" {
  value = aws_redshiftserverless_workgroup.this.endpoint
}

output "workgroup_arn" {
  value = aws_redshiftserverless_workgroup.this.arn
}
