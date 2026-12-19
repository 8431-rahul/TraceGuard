"""Safe staged Iceberg and quarantine writers keeping Phase 1 Parquet untouched."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame

from traceguard.spark_engine.config import validate_spark_identifier


def overwrite_iceberg_table(df: DataFrame, table_fqn: str) -> int:
    """Atomically replace table contents using Iceberg DataFrameWriterV2 overwrite."""
    safe_table = validate_spark_identifier(table_fqn, allow_dotted=True, max_parts=3)
    row_count = df.count()
    df.writeTo(safe_table).using("iceberg").createOrReplace()
    return row_count


def write_iceberg_overwrite_data(df: DataFrame, table_fqn: str) -> int:
    """Preserve declared table schema & partitioning while overwriting all Iceberg rows."""
    safe_table = validate_spark_identifier(table_fqn, allow_dotted=True, max_parts=3)
    row_count = df.count()
    # Spark Iceberg V2 overwrite via temp view preserves existing table DDL & partitioning
    temp_view = f"_tg_stage_{safe_table.replace('.', '_')}"
    df.createOrReplaceTempView(temp_view)
    df.sparkSession.sql(f"INSERT OVERWRITE {safe_table} SELECT * FROM {temp_view}")
    return row_count


def write_iceberg_append_data(df: DataFrame, table_fqn: str) -> int:
    """Append records into an existing Iceberg table creating a new Iceberg snapshot."""
    safe_table = validate_spark_identifier(table_fqn, allow_dotted=True, max_parts=3)
    row_count = df.count()
    df.writeTo(safe_table).append()
    return row_count


def write_quarantine_parquet(df: DataFrame, output_dir: Path) -> int:
    """Persist rejected/invalid records with failure reasons separately from Silver Iceberg."""
    row_count = df.count()
    if row_count == 0:
        return 0
    output_dir.mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").parquet(output_dir.resolve().as_uri())
    return row_count
