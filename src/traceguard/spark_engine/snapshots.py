"""Apache Iceberg snapshot history, time-travel queries, & non-destructive maintenance."""

from __future__ import annotations

from typing import Any

from pyspark.sql import SparkSession

from traceguard.config.loader import TraceGuardConfig
from traceguard.spark_engine.config import ICEBERG_TABLES, validate_spark_identifier
from traceguard.spark_engine.metrics import SparkMetadataRepository


def list_table_snapshots(
    spark: SparkSession, table_fqn: str, *, limit: int | None = None
) -> list[dict[str, Any]]:
    """Return ordered Iceberg snapshot metadata identifying the active current snapshot."""
    safe_table = validate_spark_identifier(table_fqn, allow_dotted=True, max_parts=3)
    rows = spark.sql(
        f"""
        SELECT snapshot_id, parent_id, committed_at, operation, summary
        FROM {safe_table}.snapshots
        ORDER BY committed_at DESC
        """
    ).collect()
    if limit is not None:
        rows = rows[:limit]
    snapshots: list[dict[str, Any]] = []
    for idx, r in enumerate(rows):
        summary_map = dict(r["summary"] or {})
        snapshots.append(
            {
                "table_name": table_fqn,
                "snapshot_id": str(r["snapshot_id"]),
                "parent_id": str(r["parent_id"]) if r["parent_id"] is not None else None,
                "committed_at": str(r["committed_at"]),
                "operation": str(r["operation"]),
                "is_current": idx == 0,
                "added_records": int(summary_map["added-records"])
                if "added-records" in summary_map
                else None,
                "total_records": int(summary_map["total-records"])
                if "total-records" in summary_map
                else None,
                "added_files": int(summary_map["added-data-files"])
                if "added-data-files" in summary_map
                else None,
                "total_files": int(summary_map["total-data-files"])
                if "total-data-files" in summary_map
                else None,
                "total_size_bytes": int(summary_map["total-files-size"])
                if "total-files-size" in summary_map
                else None,
                "summary": summary_map,
            }
        )
    return snapshots


def query_snapshot_time_travel(
    spark: SparkSession,
    table_fqn: str,
    snapshot_id: str | int,
    *,
    limit: int = 50,
) -> dict[str, Any]:
    """Query historical records via Iceberg ``VERSION AS OF`` and compare to latest."""
    safe_table = validate_spark_identifier(table_fqn, allow_dotted=True, max_parts=3)
    snap_int = int(str(snapshot_id).strip())
    snapshots = list_table_snapshots(spark, safe_table)
    known_ids = {s["snapshot_id"] for s in snapshots}
    if str(snap_int) not in known_ids:
        raise ValueError(
            f"Snapshot '{snap_int}' not found in {safe_table}. Available: {sorted(known_ids)}"
        )

    hist_df = spark.sql(f"SELECT * FROM {safe_table} VERSION AS OF {snap_int}")
    latest_df = spark.table(safe_table)

    hist_count = hist_df.count()
    latest_count = latest_df.count()
    hist_cols = [f.name for f in hist_df.schema.fields]
    latest_cols = [f.name for f in latest_df.schema.fields]

    sample_rows = [r.asDict(recursive=True) for r in hist_df.limit(limit).collect()]
    for row in sample_rows:
        for k, v in list(row.items()):
            if not isinstance(v, (str, int, float, bool, type(None))):
                row[k] = str(v)

    rev_summary: dict[str, Any] = {}
    if "daily_revenue" in hist_cols and "daily_revenue" in latest_cols:
        h_rev = hist_df.agg({"daily_revenue": "sum"}).collect()[0][0]
        l_rev = latest_df.agg({"daily_revenue": "sum"}).collect()[0][0]
        rev_summary = {
            "historical_total_revenue": round(float(h_rev or 0.0), 2),
            "latest_total_revenue": round(float(l_rev or 0.0), 2),
        }

    return {
        "table_name": table_fqn,
        "snapshot_id": str(snap_int),
        "is_current_snapshot": bool(snapshots and snapshots[0]["snapshot_id"] == str(snap_int)),
        "historical_row_count": hist_count,
        "latest_row_count": latest_count,
        "historical_columns": hist_cols,
        "latest_columns": latest_cols,
        "revenue_comparison": rev_summary,
        "sample_rows": sample_rows,
    }


def inspect_table_maintenance_preview(
    spark: SparkSession,
    table_fqn: str,
) -> dict[str, Any]:
    """Inspect Iceberg data files, manifests, history, & non-destructive maintenance plan."""
    safe_table = validate_spark_identifier(table_fqn, allow_dotted=True, max_parts=3)
    files_rows = spark.sql(
        f"SELECT file_path, file_size_in_bytes, record_count FROM {safe_table}.files"
    ).collect()
    manifests_rows = spark.sql(
        f"SELECT path, length, added_data_files_count, deleted_data_files_count "
        f"FROM {safe_table}.manifests"
    ).collect()
    history_rows = spark.sql(
        f"SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor "
        f"FROM {safe_table}.history ORDER BY made_current_at DESC"
    ).collect()
    snapshots = list_table_snapshots(spark, safe_table)

    small_files = [
        r for r in files_rows if int(r["file_size_in_bytes"] or 0) < (1024 * 1024)
    ]
    total_bytes = sum(int(r["file_size_in_bytes"] or 0) for r in files_rows)

    return {
        "table_name": table_fqn,
        "data_file_count": len(files_rows),
        "small_file_count_under_1mb": len(small_files),
        "manifest_count": len(manifests_rows),
        "snapshot_count": len(snapshots),
        "history_entries": len(history_rows),
        "total_size_bytes": total_bytes,
        "total_size_kb": round(total_bytes / 1024.0, 2),
        "dry_run_recommendations": {
            "rewrite_data_files_recommended": len(small_files) > 10,
            "expire_snapshots_preview_retain_count": len(snapshots),
            "destructive_action_executed": False,
            "note": (
                "Dry-run metadata preview only; TraceGuard preserves all historical snapshots "
                "and data files automatically."
            ),
        },
    }


def sync_all_table_snapshots(
    spark: SparkSession,
    config: TraceGuardConfig,
    tables: list[str] | None = None,
) -> int:
    """Persist current Iceberg snapshot metadata across tables into SQLite."""
    cat = config.spark_config.iceberg.catalog_name
    target_tables = tables or [f"{cat}.{k}" for k in ICEBERG_TABLES]
    repo = SparkMetadataRepository(config.storage.metadata_db)
    exec_prov = config.anomaly_config.provenance.execution_observation_provenance.value
    biz_prov = config.anomaly_config.provenance.business_data_provenance.value
    total = 0
    for tbl in target_tables:
        snaps = list_table_snapshots(spark, tbl)
        if snaps:
            repo.record_snapshot_observations(
                table_name=tbl,
                snapshots=snaps,
                execution_provenance=exec_prov,
                business_data_provenance=biz_prov,
            )
            total += len(snaps)
    return total
