# pipelines/quality/ge_suite_loan_applications.py
"""
Great Expectations suite definition for loan_applications transformed data.

This suite is the contract between the transformation layer and Redshift.
If any expectation fails, the Airflow DAG halts before the COPY command runs.

Design principle: we define expectations here in code (not in JSON config)
so that suite changes go through code review like any other schema change.
"""

import great_expectations as gx
from great_expectations.core.expectation_configuration import ExpectationConfiguration

context = gx.get_context(project_root_dir="/opt/airflow/pipelines/quality")

suite = context.add_or_update_expectation_suite(
    expectation_suite_name="loan_applications.transformed"
)

# ─── Column existence ─────────────────────────────────────────────────────────
REQUIRED_COLUMNS = [
    "loan_id", "borrower_id", "loan_amount", "interest_rate",
    "loan_status", "originated_at", "days_past_due", "credit_score_band",
    "origination_fee", "servicing_cost", "insurance_premium", "total_cost",
    "_pipeline_run_date", "_processed_at",
]

for col in REQUIRED_COLUMNS:
    suite.add_expectation(
        ExpectationConfiguration(
            expectation_type="expect_column_to_exist",
            kwargs={"column": col},
        )
    )

# ─── Nullability ──────────────────────────────────────────────────────────────
# loan_id and borrower_id must never be null — they're the join keys
# for every downstream risk model
for col in ["loan_id", "borrower_id"]:
    suite.add_expectation(
        ExpectationConfiguration(
            expectation_type="expect_column_values_to_not_be_null",
            kwargs={"column": col},
        )
    )

# loan_amount null rate should be < 1% (some legacy records have no amount)
suite.add_expectation(
    ExpectationConfiguration(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={"column": "loan_amount", "mostly": 0.99},
    )
)

# ─── Value ranges ─────────────────────────────────────────────────────────────
suite.add_expectation(
    ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_between",
        kwargs={"column": "loan_amount", "min_value": 0, "max_value": 500000},
    )
)

suite.add_expectation(
    ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_between",
        kwargs={"column": "interest_rate", "min_value": 0.0, "max_value": 0.40},
    )
)

suite.add_expectation(
    ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_between",
        kwargs={"column": "days_past_due", "min_value": 0, "max_value": 3650},
    )
)

# ─── Categorical values ───────────────────────────────────────────────────────
suite.add_expectation(
    ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_in_set",
        kwargs={
            "column": "loan_status",
            "value_set": ["ACTIVE", "DELINQUENT", "CHARGED_OFF", "PAID_OFF", "PENDING"],
        },
    )
)

suite.add_expectation(
    ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_in_set",
        kwargs={
            "column": "credit_score_band",
            "value_set": ["DEEP_SUBPRIME", "SUBPRIME", "NEAR_PRIME", "PRIME", "SUPER_PRIME"],
        },
    )
)

# ─── Uniqueness ───────────────────────────────────────────────────────────────
# After CDC deduplication, loan_id must be unique per partition
suite.add_expectation(
    ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_unique",
        kwargs={"column": "loan_id"},
    )
)

# ─── Volume check ─────────────────────────────────────────────────────────────
# If we receive fewer than 100 records in a daily partition, something is wrong
# with DMS replication — don't silently load an empty table into Redshift
suite.add_expectation(
    ExpectationConfiguration(
        expectation_type="expect_table_row_count_to_be_between",
        kwargs={"min_value": 100, "max_value": 10_000_000},
    )
)

# ─── EDI cost consistency ─────────────────────────────────────────────────────
# total_cost should equal origination_fee + servicing_cost + insurance_premium
# This catches normalization bugs in the Glue job
suite.add_expectation(
    ExpectationConfiguration(
        expectation_type="expect_column_pair_values_to_be_equal",
        kwargs={
            "column_A": "total_cost",
            "column_B": "computed_total",  # added by a custom expectation below
            "mostly": 0.999,
        },
    )
)

context.save_expectation_suite(suite)
print("Expectation suite saved: loan_applications.transformed")
