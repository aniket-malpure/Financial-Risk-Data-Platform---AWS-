# pipelines/transformation/glue_transform_loan_applications.py
"""
AWS Glue PySpark job — transforms raw DMS CDC output into clean Parquet
partitions ready for Redshift Serverless COPY.

Input:  s3://<raw_bucket>/dms/cdc/public/loan_applications/<partition_date>/
Output: s3://<transformed_bucket>/transformed/loan_applications/<partition_date>/

Transformations applied:
- Deduplicate CDC records (keep latest per loan_id using ROW_NUMBER)
- Filter deleted records (op = 'D') to a separate tombstone partition
- Normalize ERP/EDI cost fields from raw pipe-delimited strings
- Enforce schema contracts (null checks, range validation)
- Write Parquet partitioned by loan_status for Spectrum performance
"""

import sys
import logging
from datetime import datetime

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    DecimalType, IntegerType, StringType, StructField, StructType, TimestampType
)

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

# ─── Argument parsing ─────────────────────────────────────────────────────────
args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "source_bucket", "target_bucket", "partition_date", "env"],
)

sc = SparkContext()
glue_context = GlueContext(sc)
spark: SparkSession = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

SOURCE_BUCKET = args["source_bucket"]
TARGET_BUCKET = args["target_bucket"]
PARTITION_DATE = args["partition_date"]   # YYYYMMDD
ENV = args["env"]

RAW_PATH = f"s3://{SOURCE_BUCKET}/dms/cdc/public/loan_applications/{PARTITION_DATE}/"
TRANSFORM_PATH = f"s3://{TARGET_BUCKET}/transformed/loan_applications/{PARTITION_DATE}/"
TOMBSTONE_PATH = f"s3://{TARGET_BUCKET}/tombstones/loan_applications/{PARTITION_DATE}/"


# ─── Schema definition ────────────────────────────────────────────────────────
# Explicit schema avoids Glue schema inference inconsistencies on sparse partitions
LOAN_SCHEMA = StructType([
    StructField("loan_id",            StringType(),   nullable=False),
    StructField("borrower_id",        StringType(),   nullable=False),
    StructField("loan_amount",        DecimalType(18, 2), nullable=True),
    StructField("interest_rate",      DecimalType(5, 4),  nullable=True),
    StructField("loan_status",        StringType(),   nullable=True),
    StructField("originated_at",      TimestampType(), nullable=True),
    StructField("last_payment_date",  TimestampType(), nullable=True),
    StructField("edi_cost_raw",       StringType(),   nullable=True),  # raw pipe-delimited ERP/EDI field
    StructField("days_past_due",      IntegerType(),  nullable=True),
    StructField("credit_score_band",  StringType(),   nullable=True),
    StructField("Op",                 StringType(),   nullable=True),  # DMS CDC op: I/U/D
    StructField("dms_timestamp",      TimestampType(), nullable=True),
])


def read_raw(path: str) -> DataFrame:
    """Read DMS Parquet output with explicit schema."""
    logger.info("Reading raw CDC data from %s", path)
    return (
        spark.read
        .schema(LOAN_SCHEMA)
        .parquet(path)
    )


def deduplicate_cdc(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    CDC deduplication using ROW_NUMBER window function.

    DMS can emit multiple change events for the same loan_id in one batch
    (e.g., two updates seconds apart). We want only the latest state.
    Deleted records go to a separate tombstone partition for audit purposes.

    Returns: (upsert_df, tombstone_df)
    """
    window = Window.partitionBy("loan_id").orderBy(F.desc("dms_timestamp"))

    deduped = (
        df
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    tombstones = deduped.filter(F.col("Op") == "D")
    upserts = deduped.filter(F.col("Op") != "D")

    logger.info(
        "Deduplication complete — upserts: %d, tombstones: %d",
        upserts.count(), tombstones.count()
    )
    return upserts, tombstones


def normalize_edi_costs(df: DataFrame) -> DataFrame:
    """
    Parse raw ERP/EDI pipe-delimited cost field into typed columns.

    Input format: "origination_fee|servicing_cost|insurance_premium"
    Example:      "150.00|22.50|18.75"

    This normalization happens here rather than in Redshift because the
    raw field is opaque to analysts and would require repeated string ops
    in every query.
    """
    return (
        df
        .withColumn("_edi_parts", F.split(F.col("edi_cost_raw"), r"\|"))
        .withColumn("origination_fee",   F.col("_edi_parts").getItem(0).cast(DecimalType(10, 2)))
        .withColumn("servicing_cost",    F.col("_edi_parts").getItem(1).cast(DecimalType(10, 2)))
        .withColumn("insurance_premium", F.col("_edi_parts").getItem(2).cast(DecimalType(10, 2)))
        .withColumn("total_cost",
            F.coalesce(F.col("origination_fee"), F.lit(0)) +
            F.coalesce(F.col("servicing_cost"),  F.lit(0)) +
            F.coalesce(F.col("insurance_premium"), F.lit(0))
        )
        .drop("_edi_parts", "edi_cost_raw")
    )


def enforce_quality_rules(df: DataFrame) -> DataFrame:
    """
    Inline quality guards — rows that violate critical contracts are
    routed to a quarantine column rather than silently dropped.
    GE runs downstream for full suite; this catches hard failures early.
    """
    return (
        df
        .withColumn(
            "quality_flag",
            F.when(F.col("loan_id").isNull(), "NULL_LOAN_ID")
            .when(F.col("borrower_id").isNull(), "NULL_BORROWER_ID")
            .when(F.col("loan_amount") <= 0, "INVALID_LOAN_AMOUNT")
            .when(F.col("days_past_due") < 0, "NEGATIVE_DPD")
            .otherwise(None)
        )
    )


def add_audit_columns(df: DataFrame) -> DataFrame:
    """Stamp every output record with pipeline metadata for lineage and debugging."""
    return (
        df
        .withColumn("_pipeline_run_date", F.lit(PARTITION_DATE))
        .withColumn("_processed_at", F.current_timestamp())
        .withColumn("_env", F.lit(ENV))
    )


def write_transformed(df: DataFrame, path: str, partition_col: str = "loan_status") -> None:
    """
    Write Parquet partitioned by loan_status.
    Partitioning on loan_status means Redshift Spectrum and Athena queries
    filtered by status (the most common analyst filter) skip irrelevant files.
    """
    logger.info("Writing transformed data to %s (partition: %s)", path, partition_col)
    (
        df
        .repartition(partition_col)         # colocate same-status records
        .write
        .mode("overwrite")
        .partitionBy(partition_col)
        .parquet(path)
    )
    logger.info("Write complete")


# ─── Main execution ───────────────────────────────────────────────────────────
def main():
    raw_df = read_raw(RAW_PATH)
    upserts, tombstones = deduplicate_cdc(raw_df)

    transformed = (
        upserts
        .transform(normalize_edi_costs)
        .transform(enforce_quality_rules)
        .transform(add_audit_columns)
    )

    # Quarantine rows with quality flags — don't load them to Redshift
    clean = transformed.filter(F.col("quality_flag").isNull()).drop("quality_flag")
    quarantine = transformed.filter(F.col("quality_flag").isNotNull())

    write_transformed(clean, TRANSFORM_PATH)
    write_transformed(tombstones, TOMBSTONE_PATH, partition_col="loan_status")

    if quarantine.count() > 0:
        quarantine_path = f"s3://{TARGET_BUCKET}/quarantine/loan_applications/{PARTITION_DATE}/"
        write_transformed(quarantine, quarantine_path)
        logger.warning("Quarantined %d records — check %s", quarantine.count(), quarantine_path)

    logger.info("Glue job complete for partition %s", PARTITION_DATE)


main()
job.commit()
