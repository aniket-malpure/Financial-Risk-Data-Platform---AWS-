# terraform/modules/dms/main.tf
# AWS DMS: replicates PostgreSQL CDC and ERP/EDI events into S3 landing zone

resource "aws_dms_replication_subnet_group" "this" {
  replication_subnet_group_id          = "risk-platform-dms-subnet-${var.env}"
  replication_subnet_group_description = "DMS subnet group for financial risk platform"
  subnet_ids                           = var.subnet_ids
}

# ─── Replication Instance ──────────────────────────────────────────────────────
resource "aws_dms_replication_instance" "this" {
  replication_instance_id    = "risk-platform-dms-${var.env}"
  replication_instance_class = var.replication_instance_class
  allocated_storage          = var.allocated_storage
  engine_version             = "3.5.2"

  # Multi-AZ only in prod — dev uses single-AZ for cost
  multi_az                     = var.env == "prod" ? true : false
  publicly_accessible          = false
  auto_minor_version_upgrade   = true

  replication_subnet_group_id = aws_dms_replication_subnet_group.this.replication_subnet_group_id

  tags = {
    Name        = "risk-platform-dms-${var.env}"
    Environment = var.env
  }
}

# ─── Source Endpoint: PostgreSQL (loan origination DB) ────────────────────────
resource "aws_dms_endpoint" "postgres_source" {
  endpoint_id   = "pg-loan-origination-source-${var.env}"
  endpoint_type = "source"
  engine_name   = "postgres"

  server_name   = var.source_db_host
  port          = var.source_db_port
  database_name = var.source_db_name
  username      = var.source_db_username
  password      = var.source_db_password

  # Extra connection attributes for CDC
  extra_connection_attributes = "captureDDLs=Y;heartbeatEnable=true;heartbeatFrequency=5;pluginName=pglogical"

  tags = {
    Name        = "pg-loan-origination-source-${var.env}"
    Environment = var.env
  }
}

# ─── Target Endpoint: S3 (raw landing zone) ────────────────────────────────────
resource "aws_dms_endpoint" "s3_target" {
  endpoint_id   = "s3-raw-landing-target-${var.env}"
  endpoint_type = "target"
  engine_name   = "s3"

  s3_settings {
    bucket_name             = var.target_s3_bucket
    bucket_folder           = var.target_s3_prefix
    service_access_role_arn = var.dms_role_arn
    data_format             = "parquet"
    parquet_version         = "parquet-2-0"
    compression_type        = "GZIP"

    # Partition by date for efficient Athena / Spectrum queries
    date_partition_enabled  = true
    date_partition_sequence = "YYYYMMDD"
    timestamp_column_name   = "dms_timestamp"

    # Include operation type (I/U/D) in CDC output
    include_op_for_full_load = true
    cdc_inserts_and_updates  = true
    cdc_deletes_only         = false
  }

  tags = {
    Name        = "s3-raw-landing-target-${var.env}"
    Environment = var.env
  }
}

# ─── Replication Task: PostgreSQL → S3 (Full Load + CDC) ──────────────────────
resource "aws_dms_replication_task" "pg_to_s3_cdc" {
  replication_task_id      = "pg-loan-cdc-to-s3-${var.env}"
  migration_type           = "full-load-and-cdc"
  replication_instance_arn = aws_dms_replication_instance.this.replication_instance_arn
  source_endpoint_arn      = aws_dms_endpoint.postgres_source.endpoint_arn
  target_endpoint_arn      = aws_dms_endpoint.s3_target.endpoint_arn

  table_mappings = jsonencode({
    rules = [
      {
        rule-type = "selection"
        rule-id   = "1"
        rule-name = "include-loan-tables"
        object-locator = {
          schema-name = "public"
          table-name  = "%"
        }
        rule-action = "include"
      },
      {
        # Exclude audit/log tables that don't need replication
        rule-type = "selection"
        rule-id   = "2"
        rule-name = "exclude-audit-logs"
        object-locator = {
          schema-name = "public"
          table-name  = "audit_%"
        }
        rule-action = "exclude"
      }
    ]
  })

  replication_task_settings = jsonencode({
    TargetMetadata = {
      TargetSchema             = ""
      SupportLobs              = true
      FullLobMode              = false
      LobChunkSize             = 64
      LimitedSizeLobMode       = true
      LobMaxSize               = 32768
    }
    FullLoadSettings = {
      TargetTablePrepMode      = "DO_NOTHING"
      CreatePkAfterFullLoad    = false
      StopTaskCachedChangesApplied   = false
      StopTaskCachedChangesNotApplied = false
      MaxFullLoadSubTasks      = 8
      TransactionConsistencyTimeout  = 600
      CommitRate               = 50000
    }
    Logging = {
      EnableLogging            = true
      LogComponents = [
        { Id = "SOURCE_UNLOAD", Severity = "LOGGER_SEVERITY_DEFAULT" },
        { Id = "TARGET_LOAD",   Severity = "LOGGER_SEVERITY_DEFAULT" },
        { Id = "TASK_MANAGER",  Severity = "LOGGER_SEVERITY_DEFAULT" }
      ]
    }
  })

  tags = {
    Name        = "pg-loan-cdc-to-s3-${var.env}"
    Environment = var.env
  }
}

output "replication_instance_arn" {
  value = aws_dms_replication_instance.this.replication_instance_arn
}

output "replication_task_arn" {
  value = aws_dms_replication_task.pg_to_s3_cdc.replication_task_arn
}
