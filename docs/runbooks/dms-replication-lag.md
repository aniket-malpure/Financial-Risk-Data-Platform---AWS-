# docs/runbooks/dms-replication-lag.md
# Runbook: DMS Replication Lag Spike

**Symptom:** CloudWatch alarm `risk-dms-lag-high-{env}` fires.
Airflow DAG may fail at `check_dms_lag` task with: *"DMS CDCLatencySource exceeds threshold"*

---

## Quick Diagnosis (< 5 min)

```bash
# 1. Check replication instance status
aws dms describe-replication-instances \
  --filter Name=replication-instance-id,Values=risk-platform-dms-dev

# 2. Check task status
aws dms describe-replication-tasks \
  --filter Name=replication-task-id,Values=pg-loan-cdc-to-s3-dev

# 3. Check CloudWatch for CDCLatencySource trend
aws cloudwatch get-metric-statistics \
  --namespace AWS/DMS \
  --metric-name CDCLatencySource \
  --dimensions Name=ReplicationInstanceIdentifier,Value=risk-platform-dms-dev \
  --start-time $(date -u -d '1 hour ago' +%Y-%m-%dT%H:%M:%S) \
  --end-time $(date -u +%Y-%m-%dT%H:%M:%S) \
  --period 60 \
  --statistics Maximum
```

---

## Common Causes and Fixes

### Cause 1: Replication instance CPU/memory exhausted

**Signs:** CloudWatch shows `CPUUtilization` > 90% on the replication instance.

**Fix:** Scale up the replication instance class.
```bash
# Stop the task first
aws dms stop-replication-task \
  --replication-task-arn <task_arn>

# Modify instance class (takes ~15 min, causes brief downtime)
aws dms modify-replication-instance \
  --replication-instance-arn <instance_arn> \
  --replication-instance-class dms.r5.large

# Restart task
aws dms start-replication-task \
  --replication-task-arn <task_arn> \
  --start-replication-task-type resume-processing
```

### Cause 2: Source PostgreSQL WAL slot bloat

**Signs:** Lag grows even when DMS instance is healthy. Source DB has large WAL accumulation.

**Fix:** Check and clean up the replication slot on the source DB.
```sql
-- Run on source PostgreSQL
SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) as lag
FROM pg_replication_slots;

-- If slot is inactive and lagging, drop and recreate via DMS console
-- (DMS will recreate it on next task start)
```

### Cause 3: Network throughput between source and DMS

**Signs:** Lag spikes correlate with high write volume on source during business hours.

**Fix:** Review DMS LOB settings and consider full-LOB mode for large columns.
Check `TargetMetadata.LobMaxSize` in the replication task settings.

### Cause 4: S3 target write throttling

**Signs:** DMS task logs show S3 write errors or retries.

**Fix:** Check S3 request rate and consider enabling S3 Transfer Acceleration on the target bucket.

---

## Escalation

If lag exceeds 30 minutes and none of the above fixes apply:
1. Stop the Airflow pipeline manually to prevent loading stale data
2. Page on-call via PagerDuty
3. Create incident in #data-incidents Slack channel with lag timeline from CloudWatch

**Do not manually load data into Redshift during a DMS lag incident without confirming completeness of the S3 partition.**
