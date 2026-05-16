# terraform/modules/iam/main.tf
# IAM roles: Redshift, DMS, ECS execution, ECS task

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

# ─── Redshift Serverless Role ─────────────────────────────────────────────────
resource "aws_iam_role" "redshift" {
  name = "redshift-risk-platform-${var.env}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "redshift.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "redshift_s3" {
  name = "redshift-s3-access-${var.env}"
  role = aws_iam_role.redshift.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:ListBucket", "s3:GetBucketLocation"]
        Resource = var.redshift_s3_bucket_arns
      },
      {
        Effect   = "Allow"
        Action   = ["glue:GetDatabase", "glue:GetTable", "glue:GetPartitions"]
        Resource = ["*"]
      }
    ]
  })
}

# ─── DMS Role ─────────────────────────────────────────────────────────────────
resource "aws_iam_role" "dms" {
  name = "dms-risk-platform-${var.env}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "dms.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "dms_s3" {
  name = "dms-s3-write-${var.env}"
  role = aws_iam_role.dms.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ]
      Resource = [
        var.dms_target_bucket_arn,
        "${var.dms_target_bucket_arn}/*"
      ]
    }]
  })
}

# ─── ECS Execution Role (ECR pull, CloudWatch logs) ───────────────────────────
resource "aws_iam_role" "ecs_execution" {
  name = "ecs-execution-risk-platform-${var.env}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "ecs_execution_managed" {
  role       = aws_iam_role.ecs_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

# ─── ECS Task Role (Airflow/DataHub runtime permissions) ──────────────────────
resource "aws_iam_role" "ecs_task" {
  name = "ecs-task-risk-platform-${var.env}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "ecs_task_permissions" {
  name = "ecs-task-runtime-${var.env}"
  role = aws_iam_role.ecs_task.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        # Airflow needs S3 for DAG sync and logs
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:ListBucket"]
        Resource = ["arn:aws:s3:::financial-risk-raw-${var.env}", "arn:aws:s3:::financial-risk-raw-${var.env}/*"]
      },
      {
        # Airflow triggers Glue jobs
        Effect   = "Allow"
        Action   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJob"]
        Resource = ["*"]
      },
      {
        # DataHub needs Redshift describe for lineage ingestion
        Effect   = "Allow"
        Action   = ["redshift-serverless:GetWorkgroup", "redshift-data:ExecuteStatement", "redshift-data:DescribeStatement"]
        Resource = ["*"]
      },
      {
        # Secrets Manager for DB credentials
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = ["arn:aws:secretsmanager:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:secret:risk-platform-${var.env}/*"]
      }
    ]
  })
}

output "redshift_role_arn"       { value = aws_iam_role.redshift.arn }
output "dms_role_arn"            { value = aws_iam_role.dms.arn }
output "ecs_execution_role_arn"  { value = aws_iam_role.ecs_execution.arn }
output "ecs_task_role_arn"       { value = aws_iam_role.ecs_task.arn }
