# terraform/modules/ecs/main.tf
# ECS Cluster hosting Airflow (webserver + scheduler + worker) and DataHub

resource "aws_ecs_cluster" "this" {
  name = var.cluster_name

  setting {
    name  = "containerInsights"
    value = "enabled"
  }

  tags = {
    Name        = var.cluster_name
    Environment = var.env
  }
}

resource "aws_ecs_cluster_capacity_providers" "this" {
  cluster_name       = aws_ecs_cluster.this.name
  capacity_providers = ["FARGATE", "FARGATE_SPOT"]

  default_capacity_provider_strategy {
    base              = 1
    weight            = 100
    capacity_provider = "FARGATE"
  }
}

# ─── ECR Repositories ──────────────────────────────────────────────────────────
resource "aws_ecr_repository" "airflow" {
  name                 = "airflow-risk"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecr_repository" "datahub" {
  name                 = "datahub-risk"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

# ─── Airflow — Webserver ───────────────────────────────────────────────────────
resource "aws_ecs_task_definition" "airflow_webserver" {
  family                   = "airflow-webserver-${var.env}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.airflow_cpu
  memory                   = var.airflow_memory
  execution_role_arn       = var.execution_role_arn
  task_role_arn            = var.task_role_arn

  container_definitions = jsonencode([
    {
      name      = "airflow-webserver"
      image     = var.airflow_image_uri
      essential = true
      command   = ["webserver"]
      portMappings = [{ containerPort = 8080, hostPort = 8080 }]
      environment = [
        { name = "AIRFLOW__CORE__EXECUTOR",          value = "CeleryExecutor" },
        { name = "AIRFLOW__CORE__LOAD_EXAMPLES",     value = "False" },
        { name = "REDSHIFT_ENDPOINT",                value = var.redshift_endpoint },
        { name = "S3_RAW_BUCKET",                    value = var.s3_raw_bucket },
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = "/ecs/airflow-webserver-${var.env}"
          "awslogs-region"        = "us-east-1"
          "awslogs-stream-prefix" = "airflow"
        }
      }
    }
  ])
}

resource "aws_ecs_service" "airflow_webserver" {
  name            = "airflow-webserver"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.airflow_webserver.arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.airflow.id]
    assign_public_ip = false
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.airflow.arn
    container_name   = "airflow-webserver"
    container_port   = 8080
  }

  depends_on = [aws_lb_listener.airflow]
}

# ─── Airflow — Scheduler ───────────────────────────────────────────────────────
resource "aws_ecs_task_definition" "airflow_scheduler" {
  family                   = "airflow-scheduler-${var.env}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.airflow_cpu
  memory                   = var.airflow_memory
  execution_role_arn       = var.execution_role_arn
  task_role_arn            = var.task_role_arn

  container_definitions = jsonencode([
    {
      name      = "airflow-scheduler"
      image     = var.airflow_image_uri
      essential = true
      command   = ["scheduler"]
      environment = [
        { name = "AIRFLOW__CORE__EXECUTOR",      value = "CeleryExecutor" },
        { name = "AIRFLOW__CORE__LOAD_EXAMPLES", value = "False" },
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = "/ecs/airflow-scheduler-${var.env}"
          "awslogs-region"        = "us-east-1"
          "awslogs-stream-prefix" = "airflow"
        }
      }
    }
  ])
}

resource "aws_ecs_service" "airflow_scheduler" {
  name            = "airflow-scheduler"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.airflow_scheduler.arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets         = var.private_subnet_ids
    security_groups = [aws_security_group.airflow.id]
  }
}

# ─── Security Groups ───────────────────────────────────────────────────────────
resource "aws_security_group" "airflow" {
  name        = "airflow-sg-${var.env}"
  description = "Airflow ECS tasks"
  vpc_id      = var.vpc_id

  ingress {
    from_port   = 8080
    to_port     = 8080
    protocol    = "tcp"
    cidr_blocks = ["10.0.0.0/8"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# ─── ALB for Airflow UI ────────────────────────────────────────────────────────
resource "aws_lb" "airflow" {
  name               = "airflow-alb-${var.env}"
  internal           = true
  load_balancer_type = "application"
  subnets            = var.private_subnet_ids
  security_groups    = [aws_security_group.airflow.id]
}

resource "aws_lb_target_group" "airflow" {
  name        = "airflow-tg-${var.env}"
  port        = 8080
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"

  health_check {
    path                = "/health"
    interval            = 30
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
}

resource "aws_lb_listener" "airflow" {
  load_balancer_arn = aws_lb.airflow.arn
  port              = 80
  protocol          = "HTTP"

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.airflow.arn
  }
}

output "cluster_id" {
  value = aws_ecs_cluster.this.id
}

output "airflow_ecr_url" {
  value = aws_ecr_repository.airflow.repository_url
}

output "datahub_ecr_url" {
  value = aws_ecr_repository.datahub.repository_url
}
