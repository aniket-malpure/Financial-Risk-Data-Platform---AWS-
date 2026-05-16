# monitoring/alerts/cloudwatch_alarms.py
"""
CloudWatch alarms provisioned via boto3 — run this script during bootstrap
or via the GitHub Actions CI/CD pipeline when alarm config changes.

Alarms cover:
  - DMS replication lag (data freshness SLA)
  - Airflow scheduler heartbeat (orchestration health)
  - Pipeline zero-record anomaly (catch silent failures)
  - Redshift query queue depth (analyst experience)
"""

import boto3

cw = boto3.client("cloudwatch", region_name="us-east-1")
SNS_ALERT_ARN = "arn:aws:sns:us-east-1:ACCOUNT_ID:risk-platform-alerts"
ENV = "dev"


def create_alarm(name, description, metric_name, namespace, dimensions,
                 threshold, comparison, period=300, eval_periods=2,
                 statistic="Maximum", treat_missing="notBreaching"):
    cw.put_metric_alarm(
        AlarmName=name,
        AlarmDescription=description,
        MetricName=metric_name,
        Namespace=namespace,
        Dimensions=dimensions,
        Threshold=threshold,
        ComparisonOperator=comparison,
        Period=period,
        EvaluationPeriods=eval_periods,
        Statistic=statistic,
        TreatMissingData=treat_missing,
        AlarmActions=[SNS_ALERT_ARN],
        OKActions=[SNS_ALERT_ARN],
    )
    print(f"  Created: {name}")


alarms = [
    # ── DMS replication lag ────────────────────────────────────────────────────
    {
        "name": f"risk-dms-lag-high-{ENV}",
        "description": (
            "DMS CDC source lag exceeded 5 minutes. "
            "Pipeline may load stale data. Check replication instance health."
        ),
        "metric_name": "CDCLatencySource",
        "namespace": "AWS/DMS",
        "dimensions": [
            {"Name": "ReplicationInstanceIdentifier", "Value": f"risk-platform-dms-{ENV}"}
        ],
        "threshold": 300,
        "comparison": "GreaterThanThreshold",
        "period": 300,
        "eval_periods": 2,
    },

    # ── Airflow scheduler missing heartbeat ────────────────────────────────────
    # The Airflow scheduler emits a custom metric every 30s.
    # If we see 0 datapoints for 5 minutes, the scheduler is down.
    {
        "name": f"risk-airflow-scheduler-heartbeat-{ENV}",
        "description": (
            "Airflow scheduler heartbeat missing for 5 minutes. "
            "DAGs will not be triggered. Check ECS service status."
        ),
        "metric_name": "SchedulerHeartbeat",
        "namespace": "RiskPlatform/Airflow",
        "dimensions": [{"Name": "Environment", "Value": ENV}],
        "threshold": 1,
        "comparison": "LessThanThreshold",
        "period": 300,
        "eval_periods": 1,
        "statistic": "Sum",
        "treat_missing": "breaching",   # missing heartbeat IS the alert condition
    },

    # ── Pipeline zero-record anomaly ───────────────────────────────────────────
    # If a daily pipeline partition loads 0 records, something is wrong
    # (DMS stalled, S3 prefix misconfigured, GE rejected everything)
    {
        "name": f"risk-pipeline-zero-records-{ENV}",
        "description": (
            "Risk pipeline loaded 0 records for current partition. "
            "Check DMS replication, Glue job logs, and GE validation results."
        ),
        "metric_name": "RecordsLoaded",
        "namespace": "RiskPlatform/Pipeline",
        "dimensions": [{"Name": "Environment", "Value": ENV}],
        "threshold": 1,
        "comparison": "LessThanThreshold",
        "period": 86400,    # 24h — one data point per pipeline run
        "eval_periods": 1,
        "statistic": "Sum",
        "treat_missing": "breaching",
    },

    # ── Redshift query queue depth ─────────────────────────────────────────────
    {
        "name": f"risk-redshift-queue-depth-{ENV}",
        "description": (
            "Redshift Serverless query queue depth > 10. "
            "Analysts are waiting. Consider increasing base RPU capacity."
        ),
        "metric_name": "QueriesQueued",
        "namespace": "AWS/Redshift-Serverless",
        "dimensions": [{"Name": "WorkgroupName", "Value": f"risk-platform-{ENV}"}],
        "threshold": 10,
        "comparison": "GreaterThanThreshold",
        "period": 60,
        "eval_periods": 5,
        "statistic": "Maximum",
    },

    # ── ECS Airflow memory high ────────────────────────────────────────────────
    {
        "name": f"risk-airflow-memory-high-{ENV}",
        "description": "Airflow ECS task memory > 85%. Risk of OOM kill.",
        "metric_name": "MemoryUtilization",
        "namespace": "AWS/ECS",
        "dimensions": [
            {"Name": "ClusterName", "Value": f"financial-risk-platform-{ENV}"},
            {"Name": "ServiceName", "Value": "airflow-scheduler"},
        ],
        "threshold": 85,
        "comparison": "GreaterThanThreshold",
        "period": 60,
        "eval_periods": 3,
        "statistic": "Average",
    },
]

print(f"Creating {len(alarms)} CloudWatch alarms for environment: {ENV}")
for alarm in alarms:
    create_alarm(**alarm)

print("Done.")
