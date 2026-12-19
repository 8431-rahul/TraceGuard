"""Spark CSV & Iceberg dataset readers preserving Phase 1 explicit source schemas."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

CUSTOMERS_RAW_SPARK_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("customer_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("city", StringType(), True),
        StructField("registration_date", StringType(), True),
        StructField("customer_segment", StringType(), True),
    ]
)

ORDERS_RAW_SPARK_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("transaction_amount", DoubleType(), True),
        StructField("order_status", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("order_timestamp", StringType(), True),
        StructField("merchant_id", StringType(), True),
    ]
)


def read_raw_customers_csv(spark: SparkSession, csv_path: Path) -> DataFrame:
    """Read raw customers CSV via Spark with explicit Phase 1 schema."""
    if not csv_path.is_file():
        raise FileNotFoundError(f"Customers CSV not found: {csv_path}")
    return (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(CUSTOMERS_RAW_SPARK_SCHEMA)
        .csv(csv_path.resolve().as_uri())
    )


def read_raw_orders_csv(spark: SparkSession, csv_path: Path) -> DataFrame:
    """Read raw orders CSV via Spark with explicit Phase 1 schema."""
    if not csv_path.is_file():
        raise FileNotFoundError(f"Orders CSV not found: {csv_path}")
    return (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(ORDERS_RAW_SPARK_SCHEMA)
        .csv(csv_path.resolve().as_uri())
    )


def read_iceberg_table(spark: SparkSession, table_fqn: str) -> DataFrame:
    """Read an Iceberg table cleanly without modifying Phase 1 Parquet storage."""
    return spark.table(table_fqn)
