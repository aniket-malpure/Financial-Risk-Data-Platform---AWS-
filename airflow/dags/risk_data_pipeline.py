# airflow/dags/risk_data_pipeline.py
"""
Financial Risk Data Pipeline — Master DAG

Flow:
  1. Check DMS replication lag (fail fast if > threshold)
  2. Trigger Glue transformation job (raw S3 → cleaned S3)
  3. Run Great Expectations quality suite on transformed data
  4. Load cleaned records into Redshift Serverless
  5. Refresh Redshift materialized views
  6. Emit DataHub lineage run event
  7. Alert on any step failure via SNS
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta

import boto3
from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.redshift_sql import RedshiftSQLOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger(__name__)

ENV = Variable.get("environment", default_var="dev")
S3_RAW_BUCKET = Variable.get("s3_raw_bucket")
S3_TRANSFORMED_BUCKET = Variable.get("s3_transformed_bucket")
REDSHIFT_CONN_ID = "redshift_serverless"
SNS_ALERT_ARN = Variable.get("sns_alert_arn")
DATAHUB_GMS_URL = Variable.get("datahub_gms_url")
DMS_REPLICATION_TASK_ARN = Variable.get("dms_replication_task_arn")

# DMS replication lag threshold in seconds
# Above this, we hold the load and alert instead of loading stale data
DMS_LAG_THRESHOLD_SECONDS = 300

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": lambda ctx: _send_sns_alert(ctx, SNS_ALERT_ARN),
}

with DAG(
    dag_id="risk_data_pipeline",
    description="End-to-end financial risk data pipeline: DMS → Glue → GE → Redshift → DataHub",
    schedule_interval="0 6 * * *",   # 06:00 UTC daily — after overnight DMS batches settle
    start_date=datetime(2025, 3, 1),
    catchup=False,
    max_active_runs=1,               # never run two instances concurrently
    tags=["risk", "pipeline", "production"],
    default_args=default_args,
) as dag:

    # ── 1. Check DMS replication lag ──────────────────────────────────────────
    @task(task_id="check_dms_lag")
    def check_dms_lag():
        """
        Queries DMS replication task metrics. Fails the task if replication lag
        exceeds DMS_LAG_THRESHOLD_SECONDS, preventing us from loading stale data.
        """
        client = boto3.client("dms", region_name="us-east-1")
        response = client.describe_replication_task_assessment_runs(
            Filters=[{"Name": "replication-task-arn", "Values": [DMS_REPLICATION_TASK_ARN]}]
        )

        # Fetch CDCLatencySource from CloudWatch instead of DMS API (more reliable)
        cw = boto3.client("cloudwatch", region_name="us-east-1")
        metrics = cw.get_metric_statistics(
            Namespace="AWS/DMS",
            MetricName="CDCLatencySource",
            Dimensions=[{"Name": "ReplicationInstanceIdentifier", "Value": f"risk-platform-dms-{ENV}"}],
            StartTime=datetime.utcnow() - timedelta(minutes=10),
            EndTime=datetime.utcnow(),
            Period=300,
            Statistics=["Maximum"],
        )

        if not metrics["Datapoints"]:
            logger.warning("No DMS lag datapoints found — proceeding cautiously")
            return

        lag = max(dp["Maximum"] for dp in metrics["Datapoints"])
        logger.info("DMS CDCLatencySource: %s seconds", lag)

        if lag > DMS_LAG_THRESHOLD_SECONDS:
            raise ValueError(
                f"DMS replication lag ({lag}s) exceeds threshold ({DMS_LAG_THRESHOLD_SECONDS}s). "
                "Halting pipeline to avoid loading incomplete data."
            )

    # ── 2. Wait for DMS S3 partition for today ────────────────────────────────
    today_partition = "{{ ds_nodash }}"   # YYYYMMDD

    wait_for_dms_partition = S3KeySensor(
        task_id="wait_for_dms_s3_partition",
        bucket_name=S3_RAW_BUCKET,
        bucket_key=f"dms/cdc/public/loan_applications/{today_partition}/_SUCCESS",
        aws_conn_id="aws_default",
        poke_interval=60,
        timeout=60 * 60,   # wait up to 1 hour before failing
        mode="reschedule", # release the worker slot while waiting
    )

    # ── 3. Glue transformation job ────────────────────────────────────────────
    run_glue_transformation = GlueJobOperator(
        task_id="run_glue_transformation",
        job_name=f"risk-platform-transform-{ENV}",
        aws_conn_id="aws_default",
        script_args={
            "--source_bucket": S3_RAW_BUCKET,
            "--target_bucket": S3_TRANSFORMED_BUCKET,
            "--partition_date": "{{ ds_nodash }}",
            "--env": ENV,
        },
        wait_for_completion=True,
        verbose=True,
    )

    # ── 4. Great Expectations data quality ────────────────────────────────────
    @task(task_id="run_quality_checks")
    def run_quality_checks(partition_date: str):
        """
        Runs GE checkpoint against the transformed S3 partition.
        Raises on any validation failure — the Redshift load step will not
        run if quality checks fail.
        """
        import great_expectations as gx

        context = gx.get_context(project_root_dir="/opt/airflow/pipelines/quality")
        result = context.run_checkpoint(
            checkpoint_name="risk_pipeline_checkpoint",
            batch_request={
                "datasource_name": "s3_transformed",
                "data_connector_name": "s3_partition_connector",
                "data_asset_name": "loan_applications_transformed",
                "batch_spec_passthrough": {
                    "s3_prefix": f"transformed/loan_applications/{partition_date}/"
                },
            },
        )

        if not result["success"]:
            failed = [
                r["expectation_config"]["expectation_type"]
                for r in result["results"]
                if not r["success"]
            ]
            raise ValueError(f"Quality checks failed: {failed}")

        logger.info("All quality checks passed for partition %s", partition_date)

    # ── 5. Load into Redshift Serverless ──────────────────────────────────────
    load_to_redshift = RedshiftSQLOperator(
        task_id="load_to_redshift",
        redshift_conn_id=REDSHIFT_CONN_ID,
        sql="sql/procedures/load_loan_applications.sql",
        parameters={
            "partition_date": "{{ ds_nodash }}",
            "s3_bucket": S3_TRANSFORMED_BUCKET,
        },
    )

    # ── 6. Refresh materialized views ─────────────────────────────────────────
    refresh_materialized_views = RedshiftSQLOperator(
        task_id="refresh_materialized_views",
        redshift_conn_id=REDSHIFT_CONN_ID,
        sql="""
            REFRESH MATERIALIZED VIEW risk.mv_borrower_payment_summary;
            REFRESH MATERIALIZED VIEW risk.mv_edi_cost_aggregates;
            REFRESH MATERIALIZED VIEW risk.mv_risk_score_daily;
        """,
    )

    # ── 7. Emit DataHub lineage run event ─────────────────────────────────────
    @task(task_id="emit_datahub_lineage")
    def emit_datahub_lineage(partition_date: str):
        """
        Posts a DataHub pipeline run event so lineage is updated automatically.
        This keeps the DataHub graph current without manual recipe re-runs.
        """
        import requests

        payload = {
            "aspect": {
                "__type": "DataProcessInstanceRunEvent",
                "status": "COMPLETE",
                "timestampMillis": int(datetime.utcnow().timestamp() * 1000),
                "result": {"type": "SUCCESS", "nativeResultType": "airflow_success"},
            },
            "entityType": "dataProcessInstance",
            "entityUrn": f"urn:li:dataProcessInstance:risk_pipeline_{partition_date}",
            "changeType": "UPSERT",
        }

        response = requests.post(
            f"{DATAHUB_GMS_URL}/aspects?action=ingestProposal",
            json={"proposal": payload},
            headers={"Content-Type": "application/json"},
            timeout=30,
        )
        response.raise_for_status()
        logger.info("DataHub lineage event emitted for partition %s", partition_date)

    # ── 8. SNS alert on any failure ───────────────────────────────────────────
    @task(task_id="send_success_notification", trigger_rule=TriggerRule.ALL_SUCCESS)
    def send_success_notification(partition_date: str):
        sns = boto3.client("sns", region_name="us-east-1")
        sns.publish(
            TopicArn=SNS_ALERT_ARN,
            Subject=f"[{ENV.upper()}] Risk Pipeline — SUCCESS {partition_date}",
            Message=f"All steps completed successfully for partition {partition_date}.",
        )

    # ── DAG wiring ────────────────────────────────────────────────────────────
    partition_date = "{{ ds_nodash }}"

    (
        check_dms_lag()
        >> wait_for_dms_partition
        >> run_glue_transformation
        >> run_quality_checks(partition_date)
        >> load_to_redshift
        >> refresh_materialized_views
        >> emit_datahub_lineage(partition_date)
        >> send_success_notification(partition_date)
    )


def _send_sns_alert(context, topic_arn: str) -> None:
    """Callback fired on any task failure — sends SNS alert with task context."""
    task_instance = context.get("task_instance")
    sns = boto3.client("sns", region_name="us-east-1")
    sns.publish(
        TopicArn=topic_arn,
        Subject=f"[FAILURE] Risk Pipeline — {task_instance.task_id}",
        Message=(
            f"DAG: {task_instance.dag_id}\n"
            f"Task: {task_instance.task_id}\n"
            f"Execution date: {context['execution_date']}\n"
            f"Log: {task_instance.log_url}"
        ),
    )
