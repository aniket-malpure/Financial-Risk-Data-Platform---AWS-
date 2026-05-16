# tests/unit/test_glue_transformation.py
"""
Unit tests for glue_transform_loan_applications.py

Uses PySpark in local mode — no AWS credentials or Glue context needed.
Run: pytest tests/unit/ -v
"""

import pytest
from decimal import Decimal
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType, IntegerType, StringType, StructField, StructType, TimestampType
)

# Import the transformation functions directly
# The Glue job is structured as importable functions to make this possible
import sys
sys.path.insert(0, "pipelines/transformation")


@pytest.fixture(scope="session")
def spark():
    """Local Spark session for testing — no cluster needed."""
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("risk-platform-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


@pytest.fixture
def sample_cdc_df(spark):
    """Sample DMS CDC output with realistic edge cases."""
    data = [
        # Normal upsert — should be kept
        ("LOAN-001", "BRRWR-A", Decimal("10000.00"), Decimal("0.2400"), "ACTIVE",
         datetime(2025, 1, 15), datetime(2025, 3, 1), "150.00|22.50|18.75",
         0, "SUBPRIME", "U", datetime(2025, 3, 15, 6, 0, 0)),

        # Duplicate of LOAN-001 — older timestamp — should be dropped by dedup
        ("LOAN-001", "BRRWR-A", Decimal("10000.00"), Decimal("0.2400"), "DELINQUENT",
         datetime(2025, 1, 15), None, "150.00|22.50|18.75",
         30, "SUBPRIME", "U", datetime(2025, 3, 15, 5, 55, 0)),   # 5 min earlier

        # Delete record — should go to tombstones, not upserts
        ("LOAN-002", "BRRWR-B", Decimal("5000.00"), None, "PAID_OFF",
         datetime(2024, 6, 1), datetime(2025, 2, 28), "75.00|10.00|0.00",
         0, "NEAR_PRIME", "D", datetime(2025, 3, 15, 6, 1, 0)),

        # Insert with null amount — should get quality_flag = INVALID_LOAN_AMOUNT
        ("LOAN-003", "BRRWR-C", None, Decimal("0.3200"), "ACTIVE",
         datetime(2025, 2, 1), None, "200.00|30.00|25.00",
         0, "DEEP_SUBPRIME", "I", datetime(2025, 3, 15, 6, 0, 30)),

        # Negative DPD — should get quality_flag = NEGATIVE_DPD
        ("LOAN-004", "BRRWR-D", Decimal("8000.00"), Decimal("0.2800"), "ACTIVE",
         datetime(2025, 2, 10), None, "120.00|18.00|15.00",
         -5, "SUBPRIME", "I", datetime(2025, 3, 15, 6, 0, 45)),

        # Null borrower_id — should get quality_flag = NULL_BORROWER_ID
        ("LOAN-005", None, Decimal("3000.00"), Decimal("0.3500"), "ACTIVE",
         datetime(2025, 3, 1), None, "45.00|8.00|0.00",
         0, "DEEP_SUBPRIME", "I", datetime(2025, 3, 15, 6, 0, 20)),
    ]

    schema = StructType([
        StructField("loan_id",           StringType(),   False),
        StructField("borrower_id",       StringType(),   True),
        StructField("loan_amount",       DecimalType(18,2), True),
        StructField("interest_rate",     DecimalType(5,4),  True),
        StructField("loan_status",       StringType(),   True),
        StructField("originated_at",     TimestampType(), True),
        StructField("last_payment_date", TimestampType(), True),
        StructField("edi_cost_raw",      StringType(),   True),
        StructField("days_past_due",     IntegerType(),  True),
        StructField("credit_score_band", StringType(),   True),
        StructField("Op",                StringType(),   True),
        StructField("dms_timestamp",     TimestampType(), False),
    ])

    return spark.createDataFrame(data, schema)


class TestDeduplicateCDC:

    def test_keeps_latest_per_loan_id(self, spark, sample_cdc_df):
        from glue_transform_loan_applications import deduplicate_cdc

        upserts, _ = deduplicate_cdc(sample_cdc_df)

        # LOAN-001 had two records — only the latest (ACTIVE at 06:00) should survive
        loan_001 = upserts.filter(F.col("loan_id") == "LOAN-001")
        assert loan_001.count() == 1
        assert loan_001.first()["loan_status"] == "ACTIVE"

    def test_routes_deletes_to_tombstones(self, spark, sample_cdc_df):
        from glue_transform_loan_applications import deduplicate_cdc

        upserts, tombstones = deduplicate_cdc(sample_cdc_df)

        loan_002_upserts = upserts.filter(F.col("loan_id") == "LOAN-002")
        loan_002_tombstones = tombstones.filter(F.col("loan_id") == "LOAN-002")

        assert loan_002_upserts.count() == 0, "Deleted record should not appear in upserts"
        assert loan_002_tombstones.count() == 1, "Deleted record should appear in tombstones"

    def test_no_upsert_duplicates(self, spark, sample_cdc_df):
        from glue_transform_loan_applications import deduplicate_cdc

        upserts, _ = deduplicate_cdc(sample_cdc_df)
        unique_loan_ids = upserts.select("loan_id").distinct().count()
        assert upserts.count() == unique_loan_ids, "Upserts should have unique loan_ids after dedup"


class TestNormalizeEDICosts:

    def test_parses_pipe_delimited_costs(self, spark, sample_cdc_df):
        from glue_transform_loan_applications import deduplicate_cdc, normalize_edi_costs

        upserts, _ = deduplicate_cdc(sample_cdc_df)
        result = normalize_edi_costs(upserts)

        loan_001 = result.filter(F.col("loan_id") == "LOAN-001").first()
        assert float(loan_001["origination_fee"]) == pytest.approx(150.00)
        assert float(loan_001["servicing_cost"])  == pytest.approx(22.50)
        assert float(loan_001["insurance_premium"]) == pytest.approx(18.75)

    def test_total_cost_equals_sum_of_parts(self, spark, sample_cdc_df):
        from glue_transform_loan_applications import deduplicate_cdc, normalize_edi_costs

        upserts, _ = deduplicate_cdc(sample_cdc_df)
        result = normalize_edi_costs(upserts)

        # total_cost = origination_fee + servicing_cost + insurance_premium
        loan_001 = result.filter(F.col("loan_id") == "LOAN-001").first()
        expected_total = 150.00 + 22.50 + 18.75
        assert float(loan_001["total_cost"]) == pytest.approx(expected_total)

    def test_raw_edi_column_dropped(self, spark, sample_cdc_df):
        from glue_transform_loan_applications import deduplicate_cdc, normalize_edi_costs

        upserts, _ = deduplicate_cdc(sample_cdc_df)
        result = normalize_edi_costs(upserts)
        assert "edi_cost_raw" not in result.columns


class TestEnforceQualityRules:

    def test_flags_null_borrower(self, spark, sample_cdc_df):
        from glue_transform_loan_applications import deduplicate_cdc, normalize_edi_costs, enforce_quality_rules

        upserts, _ = deduplicate_cdc(sample_cdc_df)
        result = enforce_quality_rules(normalize_edi_costs(upserts))

        loan_005 = result.filter(F.col("loan_id") == "LOAN-005").first()
        assert loan_005["quality_flag"] == "NULL_BORROWER_ID"

    def test_flags_negative_dpd(self, spark, sample_cdc_df):
        from glue_transform_loan_applications import deduplicate_cdc, normalize_edi_costs, enforce_quality_rules

        upserts, _ = deduplicate_cdc(sample_cdc_df)
        result = enforce_quality_rules(normalize_edi_costs(upserts))

        loan_004 = result.filter(F.col("loan_id") == "LOAN-004").first()
        assert loan_004["quality_flag"] == "NEGATIVE_DPD"

    def test_clean_records_have_no_flag(self, spark, sample_cdc_df):
        from glue_transform_loan_applications import deduplicate_cdc, normalize_edi_costs, enforce_quality_rules

        upserts, _ = deduplicate_cdc(sample_cdc_df)
        result = enforce_quality_rules(normalize_edi_costs(upserts))

        loan_001 = result.filter(F.col("loan_id") == "LOAN-001").first()
        assert loan_001["quality_flag"] is None
