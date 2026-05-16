-- sql/ddl/risk_schema.sql
-- Redshift Serverless DDL for the financial risk decisioning warehouse
-- Run once during bootstrap; subsequent schema changes go through migration scripts

-- ─── Schema ────────────────────────────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS risk;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS spectrum_raw;  -- external schema over S3

-- ─── External Schema (Redshift Spectrum → S3) ──────────────────────────────────
-- Spectrum lets analysts query raw/transformed S3 directly without loading
-- Useful for ad-hoc backfill debugging without touching the warehouse
CREATE EXTERNAL SCHEMA IF NOT EXISTS spectrum_raw
FROM DATA CATALOG
DATABASE 'risk_platform_raw'
IAM_ROLE 'arn:aws:iam::ACCOUNT_ID:role/redshift-risk-platform-ENVIRONMENT'
CREATE EXTERNAL DATABASE IF NOT EXISTS;

-- ─── Core Tables ───────────────────────────────────────────────────────────────

-- Borrower dimension: one row per borrower, SCD-managed
CREATE TABLE IF NOT EXISTS risk.dim_borrower (
    borrower_sk         BIGINT IDENTITY(1,1)    NOT NULL,
    borrower_id         VARCHAR(64)             NOT NULL,
    credit_score_band   VARCHAR(20)             NOT NULL,
    first_loan_date     DATE,
    state_code          CHAR(2),
    is_current          BOOLEAN                 DEFAULT TRUE,
    valid_from          TIMESTAMP               NOT NULL,
    valid_to            TIMESTAMP               DEFAULT '9999-12-31'::TIMESTAMP,
    _loaded_at          TIMESTAMP               DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (borrower_sk),
    UNIQUE (borrower_id, valid_from)
)
DISTKEY (borrower_id)
SORTKEY (valid_from);

-- Loan fact table: one row per loan, CDC-loaded daily
CREATE TABLE IF NOT EXISTS risk.fact_loan (
    loan_sk             BIGINT IDENTITY(1,1)    NOT NULL,
    loan_id             VARCHAR(64)             NOT NULL,
    borrower_sk         BIGINT                  NOT NULL,
    loan_amount         DECIMAL(18,2),
    interest_rate       DECIMAL(5,4),
    loan_status         VARCHAR(20)             NOT NULL,
    days_past_due       INTEGER                 DEFAULT 0,
    originated_at       TIMESTAMP,
    last_payment_date   TIMESTAMP,
    origination_fee     DECIMAL(10,2),
    servicing_cost      DECIMAL(10,2),
    insurance_premium   DECIMAL(10,2),
    total_cost          DECIMAL(10,2),
    partition_date      CHAR(8)                 NOT NULL,   -- YYYYMMDD source partition
    _pipeline_run_date  CHAR(8),
    _loaded_at          TIMESTAMP               DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (loan_sk),
    FOREIGN KEY (borrower_sk) REFERENCES risk.dim_borrower(borrower_sk)
)
DISTKEY (borrower_sk)      -- co-locates with dim_borrower for fast joins
COMPOUND SORTKEY (loan_status, originated_at);  -- most queries filter on status + date range

-- ERP/EDI cost reference: normalized ERP cost records linked to loans
CREATE TABLE IF NOT EXISTS risk.fact_edi_costs (
    edi_cost_sk         BIGINT IDENTITY(1,1)    NOT NULL,
    loan_id             VARCHAR(64)             NOT NULL,
    cost_type           VARCHAR(50),
    cost_amount         DECIMAL(12,2),
    effective_date      DATE,
    edi_transaction_id  VARCHAR(128),
    source_system       VARCHAR(50),            -- which ERP/EDI system originated this
    partition_date      CHAR(8)                 NOT NULL,
    _loaded_at          TIMESTAMP               DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (edi_cost_sk)
)
DISTKEY (loan_id)
SORTKEY (effective_date);

-- Staging table for COPY command — truncate/swap pattern keeps fact_loan consistent
CREATE TABLE IF NOT EXISTS staging.loan_applications_stage (LIKE risk.fact_loan);

-- ─── Utility: track pipeline loads ────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS risk.pipeline_runs (
    run_id              BIGINT IDENTITY(1,1),
    dag_id              VARCHAR(100),
    partition_date      CHAR(8),
    records_loaded      INTEGER,
    records_quarantined INTEGER,
    quality_passed      BOOLEAN,
    started_at          TIMESTAMP,
    completed_at        TIMESTAMP,
    PRIMARY KEY (run_id)
)
DISTSTYLE ALL;   -- small reference table — broadcast to all nodes
