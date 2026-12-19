"""PySpark Bronze, Silver, & Gold transformations matching Phase 1 reference semantics."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from traceguard.config.models import DatasetQualityRules


def build_bronze_customers_df(
    raw_df: DataFrame,
    *,
    execution_provenance: str,
    business_data_provenance: str,
) -> DataFrame:
    """Preserve raw customer columns and append Phase 7A provenance metadata."""
    return (
        raw_df.withColumn("execution_provenance", F.lit(execution_provenance))
        .withColumn("business_data_provenance", F.lit(business_data_provenance))
        .withColumn("ingested_at", F.current_timestamp())
    )


def build_bronze_orders_df(
    raw_df: DataFrame,
    *,
    execution_provenance: str,
    business_data_provenance: str,
) -> DataFrame:
    """Preserve raw order columns and append Phase 7A provenance metadata."""
    return (
        raw_df.withColumn("execution_provenance", F.lit(execution_provenance))
        .withColumn("business_data_provenance", F.lit(business_data_provenance))
        .withColumn("ingested_at", F.current_timestamp())
    )


def clean_and_split_customers(
    raw_df: DataFrame,
    *,
    rules: DatasetQualityRules,
) -> tuple[DataFrame, DataFrame, dict[str, Any]]:
    """Standardize types, enforce quality rules, & split valid Silver vs quarantined rows."""
    df = raw_df
    for str_col in ("customer_id", "customer_name", "email", "city", "customer_segment"):
        if str_col in df.columns:
            df = df.withColumn(str_col, F.trim(F.col(str_col)))

    df = df.withColumn("_raw_reg_date", F.col("registration_date")).withColumn(
        "registration_date", F.to_timestamp(F.col("registration_date"))
    )

    reason_parts = []
    for col_name in rules.non_null_columns:
        if col_name in df.columns:
            reason_parts.append(
                F.when(
                    F.col(col_name).isNull() | (F.trim(F.col(col_name).cast("string")) == ""),
                    F.lit(f"null:{col_name}"),
                )
            )
    reason_parts.append(
        F.when(
            F.col("_raw_reg_date").isNotNull() & F.col("registration_date").isNull(),
            F.lit("type:registration_date"),
        )
    )

    w_dup = Window.partitionBy("customer_id").orderBy(F.monotonically_increasing_id())
    df = df.withColumn(
        "_rn",
        F.when(F.col("customer_id").isNotNull(), F.row_number().over(w_dup)).otherwise(F.lit(1)),
    )
    reason_parts.append(
        F.when(
            F.col("customer_id").isNotNull() & (F.col("_rn") > 1),
            F.lit("duplicate:customer_id"),
        )
    )

    df = df.withColumn(
        "_quarantine_reason",
        F.concat_ws(";", *reason_parts),
    )

    total_read = df.count()
    invalid_df = df.filter(F.col("_quarantine_reason") != "").drop("_raw_reg_date", "_rn")
    valid_df = (
        df.filter(F.col("_quarantine_reason") == "")
        .drop("_raw_reg_date", "_rn", "_quarantine_reason")
        .select(
            "customer_id",
            "customer_name",
            "email",
            "city",
            "registration_date",
            "customer_segment",
        )
    )

    invalid_cnt = invalid_df.count()
    valid_cnt = valid_df.count()
    null_or_type_cnt = df.filter(
        F.col("_quarantine_reason").contains("null:")
        | F.col("_quarantine_reason").contains("type:")
    ).count()
    dup_cnt = df.filter(F.col("_quarantine_reason").contains("duplicate:")).count()
    null_pct = round((null_or_type_cnt / total_read) * 100.0, 4) if total_read else 0.0
    dup_pct = round((dup_cnt / total_read) * 100.0, 4) if total_read else 0.0

    quality_failed = (
        total_read < rules.record_count.fail_min
        or null_pct > rules.null_thresholds.fail_pct
        or dup_pct > rules.duplicate_thresholds.fail_pct
    )

    summary = {
        "records_read": total_read,
        "valid_records": valid_cnt,
        "invalid_records": invalid_cnt,
        "duplicate_count": dup_cnt,
        "null_percentage": null_pct,
        "duplicate_percentage": dup_pct,
        "quality_status": "FAIL" if quality_failed else "PASS",
    }
    return valid_df, invalid_df, summary


def clean_and_split_orders(
    raw_df: DataFrame,
    *,
    rules: DatasetQualityRules,
    valid_customers_df: DataFrame | None = None,
) -> tuple[DataFrame, DataFrame, dict[str, Any]]:
    """Validate order fields, amounts, timestamps, duplicates, & FK referential integrity."""
    df = raw_df
    for str_col in ("order_id", "customer_id", "order_status", "payment_method", "merchant_id"):
        if str_col in df.columns:
            df = df.withColumn(str_col, F.trim(F.col(str_col)))

    df = df.withColumn("_raw_order_ts", F.col("order_timestamp")).withColumn(
        "order_timestamp", F.to_timestamp(F.col("order_timestamp"))
    )
    df = df.withColumn("transaction_amount", F.col("transaction_amount").cast("double"))

    reason_parts = []
    for col_name in rules.non_null_columns:
        if col_name in df.columns:
            reason_parts.append(
                F.when(
                    F.col(col_name).isNull() | (F.trim(F.col(col_name).cast("string")) == ""),
                    F.lit(f"null:{col_name}"),
                )
            )
    reason_parts.append(
        F.when(
            F.col("_raw_order_ts").isNotNull() & F.col("order_timestamp").isNull(),
            F.lit("type:order_timestamp"),
        )
    )

    amt_rule = rules.numeric_ranges.get("transaction_amount")
    if amt_rule is not None:
        if amt_rule.min is not None:
            reason_parts.append(
                F.when(
                    F.col("transaction_amount").isNotNull()
                    & (F.col("transaction_amount") < float(amt_rule.min)),
                    F.lit("range:transaction_amount_min"),
                )
            )
        if amt_rule.max is not None:
            reason_parts.append(
                F.when(
                    F.col("transaction_amount").isNotNull()
                    & (F.col("transaction_amount") > float(amt_rule.max)),
                    F.lit("range:transaction_amount_max"),
                )
            )

    if valid_customers_df is not None:
        cust_keys = valid_customers_df.select(F.col("customer_id").alias("_fk_cust_id")).distinct()
        df = df.join(cust_keys, df["customer_id"] == F.col("_fk_cust_id"), "left")
        reason_parts.append(
            F.when(
                F.col("customer_id").isNotNull() & F.col("_fk_cust_id").isNull(),
                F.lit("fk:missing_customer"),
            )
        )

    w_dup = Window.partitionBy("order_id").orderBy(F.monotonically_increasing_id())
    df = df.withColumn(
        "_rn",
        F.when(F.col("order_id").isNotNull(), F.row_number().over(w_dup)).otherwise(F.lit(1)),
    )
    reason_parts.append(
        F.when(
            F.col("order_id").isNotNull() & (F.col("_rn") > 1),
            F.lit("duplicate:order_id"),
        )
    )

    df = df.withColumn("_quarantine_reason", F.concat_ws(";", *reason_parts))

    drop_cols = ["_raw_order_ts", "_rn"]
    if "_fk_cust_id" in df.columns:
        drop_cols.append("_fk_cust_id")

    total_read = df.count()
    invalid_df = df.filter(F.col("_quarantine_reason") != "").drop(*drop_cols)
    valid_df = (
        df.filter(F.col("_quarantine_reason") == "")
        .drop(*drop_cols, "_quarantine_reason")
        .select(
            "order_id",
            "customer_id",
            "transaction_amount",
            "order_status",
            "payment_method",
            "order_timestamp",
            "merchant_id",
        )
    )

    invalid_cnt = invalid_df.count()
    valid_cnt = valid_df.count()
    dup_cnt = df.filter(F.col("_quarantine_reason").contains("duplicate:")).count()
    fk_err_cnt = df.filter(F.col("_quarantine_reason").contains("fk:")).count()
    range_err_cnt = df.filter(F.col("_quarantine_reason").contains("range:")).count()
    null_cnt = df.filter(F.col("_quarantine_reason").contains("null:")).count()
    null_pct = round((null_cnt / total_read) * 100.0, 4) if total_read else 0.0
    dup_pct = round((dup_cnt / total_read) * 100.0, 4) if total_read else 0.0
    out_pct = round((range_err_cnt / total_read) * 100.0, 4) if total_read else 0.0

    quality_failed = (
        total_read < rules.record_count.fail_min
        or null_pct > rules.null_thresholds.fail_pct
        or dup_pct > rules.duplicate_thresholds.fail_pct
        or (amt_rule is not None and out_pct > amt_rule.fail_outlier_pct)
    )

    summary = {
        "records_read": total_read,
        "valid_records": valid_cnt,
        "invalid_records": invalid_cnt,
        "duplicate_count": dup_cnt,
        "fk_error_count": fk_err_cnt,
        "outlier_count": range_err_cnt,
        "null_percentage": null_pct,
        "duplicate_percentage": dup_pct,
        "quality_status": "FAIL" if quality_failed else "PASS",
    }
    return valid_df, invalid_df, summary


def build_gold_daily_revenue(
    silver_customers_df: DataFrame,
    silver_orders_df: DataFrame,
) -> DataFrame:
    """Compute Gold daily revenue mart matching Phase 1 DuckDB logic verbatim."""
    c_df = silver_customers_df.alias("c")
    o_df = silver_orders_df.alias("o")

    return (
        o_df.join(c_df, F.col("o.customer_id") == F.col("c.customer_id"), "inner")
        .withColumn("order_date", F.to_date(F.col("o.order_timestamp")))
        .groupBy("order_date")
        .agg(
            F.count("*").cast("bigint").alias("transaction_count"),
            F.round(F.sum("o.transaction_amount"), 2).cast("double").alias("daily_revenue"),
            F.round(F.avg("o.transaction_amount"), 2).cast("double").alias("average_order_value"),
            F.countDistinct("c.customer_id").cast("bigint").alias("total_customers"),
        )
        .orderBy(F.col("order_date").asc())
    )
