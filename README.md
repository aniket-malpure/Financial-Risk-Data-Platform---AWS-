# Financial Risk Data Platform — AWS

A production-grade data engineering platform for financial risk decisioning. Ingests ERP/EDI and PostgreSQL operational events via AWS DMS into Redshift Serverless, orchestrated by Airflow on ECS/ECR, with end-to-end data lineage tracked in DataHub. Infrastructure is fully provisioned using Terraform.

## Architecture Overview

```
PostgreSQL (Operational DB)          ERP / EDI Systems
         │                                   │
         └──────────┬────────────────────────┘
                    │
              [AWS DMS]
              Replication
                    │
                    ▼
              [Amazon S3]
           Landing Zone (Raw)
                    │
                    ▼
         [AWS Glue / Spark]
          Transformation Layer
                    │
                    ▼
      [Redshift Serverless]
       Risk Decisioning Warehouse
                    │
              ┌─────┴─────┐
              ▼           ▼
         [Athena]    [Redshift Spectrum]
       Ad-hoc SQL    External Tables
                    │
              [DataHub]
          Lineage + Governance
                    │
              [Airflow on ECS]
            Pipeline Orchestration
```

## Stack

| Layer | Technology |
|---|---|
| Infrastructure | Terraform, AWS ECS/ECR |
| Replication | AWS DMS (PostgreSQL + ERP/EDI → S3) |
| Warehouse | Redshift Serverless, Redshift Spectrum |
| Orchestration | Apache Airflow (ECS-hosted) |
| Transformation | Python, PySpark, SQL |
| Data Quality | Great Expectations |
| Lineage & Catalog | DataHub |
| Monitoring | AWS CloudWatch, SNS Alerts |
| CI/CD | GitHub Actions |

## Repository Layout

```
financial-risk-data-platform/
├── terraform/                  # All IaC — Redshift, ECS, DMS, IAM, VPC
│   ├── modules/
│   │   ├── redshift/
│   │   ├── ecs/
│   │   ├── dms/
│   │   ├── iam/
│   │   └── vpc/
│   └── environments/
│       ├── dev/
│       └── prod/
├── airflow/                    # DAG definitions and Airflow config
│   ├── dags/
│   ├── plugins/
│   └── config/
├── pipelines/                  # Python pipeline code
│   ├── ingestion/              # DMS event readers, ERP parsers
│   ├── transformation/         # Glue/Spark transformation jobs
│   └── quality/                # Great Expectations suites
├── datahub/                    # DataHub ingestion recipes and config
│   ├── recipes/
│   └── config/
├── docker/                     # Dockerfiles for ECS services
│   ├── airflow/
│   └── datahub/
├── sql/                        # DDL, views, stored procedures
│   ├── ddl/
│   ├── views/
│   └── procedures/
├── monitoring/                 # CloudWatch dashboards and alert configs
│   ├── cloudwatch/
│   └── alerts/
├── tests/
│   ├── unit/
│   └── integration/
├── scripts/                    # Utility and bootstrap scripts
└── docs/                       # Architecture decisions, runbooks
```

## Quick Start

### Prerequisites

- AWS CLI configured with appropriate IAM permissions
- Terraform >= 1.5.0
- Docker
- Python 3.11+

### 1. Provision Infrastructure (dev)

```bash
cd terraform/environments/dev
terraform init
terraform plan -out=tfplan
terraform apply tfplan
```

### 2. Build and Push Docker Images

```bash
# Airflow
cd docker/airflow
./build_and_push.sh dev

# DataHub
cd docker/datahub
./build_and_push.sh dev
```

### 3. Deploy Airflow on ECS

```bash
# ECS service is managed by Terraform
# Trigger a fresh deploy after image push:
aws ecs update-service \
  --cluster financial-risk-platform-dev \
  --service airflow-webserver \
  --force-new-deployment
```

### 4. Bootstrap Redshift Serverless

```bash
python scripts/bootstrap_redshift.py --env dev
```

### 5. Register DataHub Lineage

```bash
datahub ingest -c datahub/recipes/redshift_recipe.yml
datahub ingest -c datahub/recipes/airflow_recipe.yml
```

## Data Flow Detail

1. **DMS Replication** — Continuous CDC from PostgreSQL loan origination DB and ERP/EDI flat files into S3 landing zone (raw Parquet + change records).
2. **Airflow DAGs** — Scheduled pipelines pick up new S3 partitions, run Glue transformation jobs, enforce Great Expectations quality contracts, and load clean records into Redshift Serverless.
3. **Redshift Serverless** — Hosts the risk decisioning warehouse. Materialized views pre-aggregate borrower payment history, ERP cost records, and EDI transaction streams for analyst consumption.
4. **DataHub** — Ingests Airflow pipeline metadata and Redshift lineage automatically. Every column-level transformation is traceable from source table to dashboard.
5. **CloudWatch** — Monitors DMS replication lag, Airflow task failure rates, Redshift query concurrency, and data freshness SLAs.

## Design Decisions

See `docs/architecture-decisions/` for full ADR log. Key decisions:

- **Redshift Serverless over provisioned**: credit portfolio volume is bursty. Serverless handles analyst query spikes without over-provisioning base capacity.
- **DMS over Fivetran for PostgreSQL source**: DMS gives finer control over CDC filter rules and replication slot management needed for loan origination CDC.
- **Airflow on ECS over MWAA**: cost control at this stage. ECS-hosted Airflow is ~60% cheaper than MWAA for our DAG volume; MWAA path is documented if we need managed scaling.

## Runbooks

- `docs/runbooks/dms-replication-lag.md` — How to diagnose and recover DMS lag spikes
- `docs/runbooks/redshift-vacuum.md` — Scheduled VACUUM and ANALYZE procedures
- `docs/runbooks/airflow-task-failures.md` — Common failure modes and resolution steps
- `docs/runbooks/datahub-lineage-gap.md` — What to do when lineage breaks after a schema change
