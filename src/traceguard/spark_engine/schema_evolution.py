"""Non-destructive Apache Iceberg schema evolution preserving historical data."""

from __future__ import annotations

from typing import Any

from pyspark.sql import SparkSession

from traceguard.config.loader import TraceGuardConfig
from traceguard.spark_engine.config import validate_spark_identifier
from traceguard.spark_engine.metrics import SparkMetadataRepository
from traceguard.spark_engine.snapshots import list_table_snapshots

_ALLOWED_ICEBERG_TYPES = {
    "STRING",
    "DOUBLE",
    "BIGINT",
    "INT",
    "BOOLEAN",
    "DATE",
    "TIMESTAMP",
}


def evolve_add_nullable_column(
    spark: SparkSession,
    config: TraceGuardConfig,
    *,
    table_fqn: str,
    column_name: str = "data_quality_tag",
    column_type: str = "STRING",
    notes: str | None = None,
) -> dict[str, Any]:
    """Safely add a nullable column to an Iceberg table without rewriting historical rows."""
    safe_table = validate_spark_identifier(table_fqn, allow_dotted=True, max_parts=3)
    clean_col = validate_spark_identifier(column_name, allow_dotted=False, max_parts=1)

    norm_type = column_type.strip().upper()
    if norm_type not in _ALLOWED_ICEBERG_TYPES:
        raise ValueError(
            f"Unsupported column type '{column_type}'. Allowed: {sorted(_ALLOWED_ICEBERG_TYPES)}"
        )

    before_df = spark.table(safe_table)
    prior_schema = [
        {"name": f.name, "type": f.dataType.simpleString(), "nullable": f.nullable}
        for f in before_df.schema.fields
    ]
    prior_cols = {f["name"] for f in prior_schema}
    snaps_before = list_table_snapshots(spark, safe_table)
    snap_before_id = snaps_before[0]["snapshot_id"] if snaps_before else None

    if clean_col in prior_cols:
        return {
            "table_name": safe_table,
            "status": "ALREADY_EXISTS",
            "column_name": clean_col,
            "column_type": norm_type,
            "prior_schema": prior_schema,
            "new_schema": prior_schema,
            "snapshot_id_before": snap_before_id,
            "snapshot_id_after": snap_before_id,
            "historical_rows_preserved": before_df.count(),
        }

    spark.sql(f"ALTER TABLE {safe_table} ADD COLUMN {clean_col} {norm_type}")

    after_df = spark.table(safe_table)
    new_schema = [
        {"name": f.name, "type": f.dataType.simpleString(), "nullable": f.nullable}
        for f in after_df.schema.fields
    ]
    snaps_after = list_table_snapshots(spark, safe_table)
    snap_after_id = snaps_after[0]["snapshot_id"] if snaps_after else snap_before_id
    row_cnt_after = after_df.count()
    sample_historical = [r.asDict(recursive=True) for r in after_df.limit(5).collect()]
    for row in sample_historical:
        for k, v in list(row.items()):
            if not isinstance(v, (str, int, float, bool, type(None))):
                row[k] = str(v)

    repo = SparkMetadataRepository(config.storage.metadata_db)
    evo_id = repo.record_schema_evolution(
        table_name=safe_table,
        change_type="ADD_NULLABLE_COLUMN",
        column_name=clean_col,
        column_type=norm_type,
        prior_schema=prior_schema,
        new_schema=new_schema,
        snapshot_id_before=snap_before_id,
        snapshot_id_after=snap_after_id,
        notes=notes
        or "Added nullable column preserving all historical Iceberg records & snapshots.",
    )

    return {
        "evolution_id": evo_id,
        "table_name": table_fqn,
        "status": "EVOLVED",
        "column_name": clean_col,
        "column_type": norm_type,
        "prior_schema": prior_schema,
        "new_schema": new_schema,
        "snapshot_id_before": snap_before_id,
        "snapshot_id_after": snap_after_id,
        "historical_rows_preserved": row_cnt_after,
        "sample_rows_with_new_column": sample_historical,
    }
