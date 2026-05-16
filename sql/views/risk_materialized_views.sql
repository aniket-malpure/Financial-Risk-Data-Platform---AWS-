-- sql/views/risk_materialized_views.sql
-- Materialized views pre-aggregate the most common analyst queries
-- Refreshed by Airflow after every successful daily load

-- ─── 1. Borrower payment summary ───────────────────────────────────────────────
-- Most-queried view: risk analysts check DPD distribution and payment history
-- daily. Without this MV, every dashboard query would scan all of fact_loan.
CREATE MATERIALIZED VIEW risk.mv_borrower_payment_summary AS
SELECT
    b.borrower_id,
    b.credit_score_band,
    COUNT(DISTINCT l.loan_id)                           AS total_loans,
    SUM(l.loan_amount)                                  AS total_exposure,
    SUM(CASE WHEN l.loan_status = 'ACTIVE'       THEN 1 ELSE 0 END) AS active_loans,
    SUM(CASE WHEN l.loan_status = 'DELINQUENT'   THEN 1 ELSE 0 END) AS delinquent_loans,
    SUM(CASE WHEN l.loan_status = 'CHARGED_OFF'  THEN 1 ELSE 0 END) AS charged_off_loans,
    MAX(l.days_past_due)                                AS max_dpd,
    AVG(l.days_past_due)                                AS avg_dpd,
    MAX(l.last_payment_date)                            AS latest_payment_date,
    MAX(l._loaded_at)                                   AS last_refreshed_at
FROM risk.fact_loan l
JOIN risk.dim_borrower b
    ON l.borrower_sk = b.borrower_sk
    AND b.is_current = TRUE
GROUP BY
    b.borrower_id,
    b.credit_score_band
WITH NO SCHEMA BINDING;

-- ─── 2. Daily risk score summary ───────────────────────────────────────────────
-- Tracks portfolio-level risk metrics by day and credit tier
-- Feeds the executive dashboard — needs to be current by 08:00 each morning
CREATE MATERIALIZED VIEW risk.mv_risk_score_daily AS
SELECT
    l.partition_date,
    b.credit_score_band,
    l.loan_status,
    COUNT(*)                                            AS loan_count,
    SUM(l.loan_amount)                                  AS total_balance,
    AVG(l.loan_amount)                                  AS avg_loan_amount,
    AVG(l.interest_rate)                                AS avg_interest_rate,
    SUM(l.days_past_due)                                AS total_dpd_days,
    AVG(l.days_past_due)                                AS avg_dpd,
    -- Charge-off rate: loans in CO / total active this period
    ROUND(
        SUM(CASE WHEN l.loan_status = 'CHARGED_OFF' THEN 1.0 ELSE 0 END) /
        NULLIF(COUNT(*), 0) * 100,
        2
    )                                                   AS charge_off_rate_pct,
    MAX(l._loaded_at)                                   AS last_refreshed_at
FROM risk.fact_loan l
JOIN risk.dim_borrower b
    ON l.borrower_sk = b.borrower_sk
    AND b.is_current = TRUE
GROUP BY
    l.partition_date,
    b.credit_score_band,
    l.loan_status
WITH NO SCHEMA BINDING;

-- ─── 3. ERP/EDI cost aggregates ────────────────────────────────────────────────
-- Summarizes ERP/EDI cost data by loan and month for Finance reporting
-- Finance runs monthly P&L queries against this — sub-second response needed
CREATE MATERIALIZED VIEW risk.mv_edi_cost_aggregates AS
SELECT
    e.loan_id,
    DATE_TRUNC('month', e.effective_date)               AS cost_month,
    e.source_system,
    SUM(CASE WHEN e.cost_type = 'origination' THEN e.cost_amount ELSE 0 END) AS total_origination,
    SUM(CASE WHEN e.cost_type = 'servicing'   THEN e.cost_amount ELSE 0 END) AS total_servicing,
    SUM(CASE WHEN e.cost_type = 'insurance'   THEN e.cost_amount ELSE 0 END) AS total_insurance,
    SUM(e.cost_amount)                                  AS total_cost,
    COUNT(DISTINCT e.edi_transaction_id)                AS transaction_count,
    MAX(e._loaded_at)                                   AS last_refreshed_at
FROM risk.fact_edi_costs e
GROUP BY
    e.loan_id,
    DATE_TRUNC('month', e.effective_date),
    e.source_system
WITH NO SCHEMA BINDING;

-- ─── 4. Deduplication helper view (not materialized — used in COPY procedure) ──
-- Analysts sometimes want the latest state per loan without worrying
-- about CDC history. This standard view gives them that cleanly.
CREATE OR REPLACE VIEW risk.v_latest_loan_state AS
SELECT *
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY loan_id
            ORDER BY _loaded_at DESC, partition_date DESC
        ) AS _rn
    FROM risk.fact_loan
)
WHERE _rn = 1;
