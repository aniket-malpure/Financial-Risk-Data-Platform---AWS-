#!/usr/bin/env python3
# scripts/bootstrap_redshift.py
"""
One-time bootstrap: creates the risk schema, tables, and external Spectrum schema
on a newly provisioned Redshift Serverless workgroup.

Usage:
    python scripts/bootstrap_redshift.py --env dev
    python scripts/bootstrap_redshift.py --env prod --dry-run
"""

import argparse
import logging
import sys
from pathlib import Path

import boto3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

WORKGROUP_NAMES = {
    "dev":  "risk-platform-dev",
    "prod": "risk-platform-prod",
}

DATABASE = "risk_db"
IAM_ROLE_ARNS = {
    "dev":  "arn:aws:iam::ACCOUNT_ID:role/redshift-risk-platform-dev",
    "prod": "arn:aws:iam::ACCOUNT_ID:role/redshift-risk-platform-prod",
}

SQL_FILES_IN_ORDER = [
    "sql/ddl/risk_schema.sql",
    "sql/views/risk_materialized_views.sql",
    "sql/procedures/load_loan_applications.sql",
]


def execute_sql(client, workgroup: str, database: str, sql: str, dry_run: bool) -> None:
    """Execute a SQL statement via Redshift Data API."""
    # Strip comments and empty statements
    statements = [
        s.strip() for s in sql.split(";")
        if s.strip() and not s.strip().startswith("--")
    ]

    for stmt in statements:
        if not stmt:
            continue

        preview = stmt[:80].replace("\n", " ")
        if dry_run:
            logger.info("[DRY RUN] Would execute: %s...", preview)
            continue

        logger.info("Executing: %s...", preview)
        response = client.execute_statement(
            WorkgroupName=workgroup,
            Database=database,
            Sql=stmt,
        )

        # Wait for completion (Redshift Data API is async)
        statement_id = response["Id"]
        _wait_for_statement(client, statement_id)


def _wait_for_statement(client, statement_id: str) -> None:
    import time
    while True:
        desc = client.describe_statement(Id=statement_id)
        status = desc["Status"]

        if status == "FINISHED":
            return
        elif status == "FAILED":
            raise RuntimeError(
                f"Statement {statement_id} failed: {desc.get('Error', 'unknown error')}"
            )
        elif status in ("ABORTED", "ALL"):
            raise RuntimeError(f"Statement {statement_id} aborted")

        logger.debug("Statement %s status: %s — waiting...", statement_id, status)
        time.sleep(2)


def patch_sql_for_env(sql: str, env: str) -> str:
    """Replace placeholder tokens in DDL with env-specific values."""
    return (
        sql
        .replace("ACCOUNT_ID", boto3.client("sts").get_caller_identity()["Account"])
        .replace("ENVIRONMENT", env)
    )


def main():
    parser = argparse.ArgumentParser(description="Bootstrap Redshift Serverless for risk platform")
    parser.add_argument("--env", choices=["dev", "prod"], required=True)
    parser.add_argument("--dry-run", action="store_true", help="Print SQL without executing")
    parser.add_argument("--region", default="us-east-1")
    args = parser.parse_args()

    workgroup = WORKGROUP_NAMES[args.env]
    client = boto3.client("redshift-data", region_name=args.region)

    logger.info("Bootstrapping Redshift Serverless — env: %s, workgroup: %s", args.env, workgroup)
    if args.dry_run:
        logger.info("DRY RUN mode — no SQL will be executed")

    for sql_file_path in SQL_FILES_IN_ORDER:
        path = Path(sql_file_path)
        if not path.exists():
            logger.error("SQL file not found: %s", path)
            sys.exit(1)

        logger.info("Processing %s", path)
        raw_sql = path.read_text()
        patched_sql = patch_sql_for_env(raw_sql, args.env)

        try:
            execute_sql(client, workgroup, DATABASE, patched_sql, dry_run=args.dry_run)
            logger.info("  Done: %s", path.name)
        except RuntimeError as e:
            logger.error("  Failed: %s — %s", path.name, e)
            sys.exit(1)

    logger.info("Bootstrap complete for environment: %s", args.env)


if __name__ == "__main__":
    main()
