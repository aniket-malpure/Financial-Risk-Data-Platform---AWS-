-- sql/procedures/load_loan_applications.sql
-- Stored procedure: safe truncate/swap COPY pattern for daily loan load
-- Called by Airflow RedshiftSQLOperator after GE quality checks pass

CREATE OR REPLACE PROCEDURE risk.load_loan_applications(
    p_partition_date  CHAR(8),      -- YYYYMMDD
    p_s3_bucket       VARCHAR(128),
    p_iam_role        VARCHAR(256)
)
AS $$
DECLARE
    v_records_before  INTEGER;
    v_records_after   INTEGER;
    v_records_loaded  INTEGER;
    v_s3_path         VARCHAR(512);
    v_started_at      TIMESTAMP;
BEGIN
    v_started_at := CURRENT_TIMESTAMP;
    v_s3_path := 's3://' || p_s3_bucket || '/transformed/loan_applications/' || p_partition_date || '/';

    -- Record count before load for audit
    SELECT COUNT(*) INTO v_records_before FROM risk.fact_loan;

    -- Step 1: Load transformed S3 data into staging
    -- Staging table mirrors fact_loan schema (created in DDL)
    TRUNCATE TABLE staging.loan_applications_stage;

    EXECUTE 'COPY staging.loan_applications_stage
        FROM ''' || v_s3_path || '''
        IAM_ROLE ''' || p_iam_role || '''
        FORMAT AS PARQUET
        SERIALIZETOJSON';

    -- Step 2: Delete existing records for this partition from fact_loan
    -- This makes the load idempotent — safe to rerun on failure
    DELETE FROM risk.fact_loan
    WHERE partition_date = p_partition_date;

    -- Step 3: Insert from staging → fact_loan with borrower dimension join
    -- dim_borrower lookup here so the fact table always has the current SK
    INSERT INTO risk.fact_loan (
        loan_id, borrower_sk, loan_amount, interest_rate, loan_status,
        days_past_due, originated_at, last_payment_date,
        origination_fee, servicing_cost, insurance_premium, total_cost,
        partition_date, _pipeline_run_date
    )
    SELECT
        s.loan_id,
        b.borrower_sk,
        s.loan_amount,
        s.interest_rate,
        s.loan_status,
        s.days_past_due,
        s.originated_at,
        s.last_payment_date,
        s.origination_fee,
        s.servicing_cost,
        s.insurance_premium,
        s.total_cost,
        s.partition_date,
        s._pipeline_run_date
    FROM staging.loan_applications_stage s
    LEFT JOIN risk.dim_borrower b
        ON s.borrower_id = b.borrower_id
        AND b.is_current = TRUE;

    -- Step 4: Upsert any new borrowers found in this partition
    -- (handles cases where borrower appears in loan data before borrower CDC arrives)
    INSERT INTO risk.dim_borrower (
        borrower_id, credit_score_band, valid_from
    )
    SELECT DISTINCT
        s.borrower_id,
        s.credit_score_band,
        CURRENT_TIMESTAMP
    FROM staging.loan_applications_stage s
    LEFT JOIN risk.dim_borrower b
        ON s.borrower_id = b.borrower_id
        AND b.is_current = TRUE
    WHERE b.borrower_sk IS NULL;

    -- Record count after load
    SELECT COUNT(*) INTO v_records_after FROM risk.fact_loan;
    v_records_loaded := v_records_after - v_records_before;

    -- Step 5: Audit trail
    INSERT INTO risk.pipeline_runs (
        dag_id, partition_date, records_loaded, quality_passed, started_at, completed_at
    )
    VALUES (
        'risk_data_pipeline',
        p_partition_date,
        v_records_loaded,
        TRUE,
        v_started_at,
        CURRENT_TIMESTAMP
    );

    RAISE INFO 'Load complete for partition %. Records loaded: %.', p_partition_date, v_records_loaded;

EXCEPTION WHEN OTHERS THEN
    -- Log the failure and re-raise so Airflow catches it
    INSERT INTO risk.pipeline_runs (
        dag_id, partition_date, records_loaded, quality_passed, started_at, completed_at
    )
    VALUES (
        'risk_data_pipeline',
        p_partition_date,
        0,
        FALSE,
        v_started_at,
        CURRENT_TIMESTAMP
    );

    RAISE EXCEPTION 'load_loan_applications failed for partition %: %', p_partition_date, SQLERRM;
END;
$$ LANGUAGE plpgsql;
