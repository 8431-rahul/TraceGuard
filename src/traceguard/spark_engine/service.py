"""High-level coordinator for Phase 7A Spark & Apache Iceberg lakehouse operations."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.spark_engine.benchmark import (
    generate_scale_benchmark_dataset,
    run_duckdb_vs_spark_benchmark,
)
from traceguard.spark_engine.config import ICEBERG_TABLES, resolve_spark_paths
from traceguard.spark_engine.iceberg_catalog import IcebergCatalogManager
from traceguard.spark_engine.lineage_integration import SparkLineageRecorder
from traceguard.spark_engine.metrics import SparkMetadataRepository
from traceguard.spark_engine.pipelines import SparkPipelineRunner
from traceguard.spark_engine.runtime import inspect_spark_runtime_status
from traceguard.spark_engine.schema_evolution import evolve_add_nullable_column
from traceguard.spark_engine.session import (
    get_or_create_spark_session,
    stop_active_spark_session,
)
from traceguard.spark_engine.snapshots import (
    inspect_table_maintenance_preview,
    list_table_snapshots,
    query_snapshot_time_travel,
    sync_all_table_snapshots,
)


class SparkLakehouseService:
    """Facade orchestrating Spark pipelines, Iceberg metadata, benchmarks, and lineage."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.repo = SparkMetadataRepository(config.storage.metadata_db)
        self.pipelines = SparkPipelineRunner(config)
        self.lineage = SparkLineageRecorder(config)

    # ------------------------------------------------------------------
    # STATUS & VALIDATION
    # ------------------------------------------------------------------
    def status(self) -> dict[str, Any]:
        """Inspect Spark/Iceberg prerequisites and recorded SQLite lakehouse counts."""
        runtime = inspect_spark_runtime_status(self.config)
        runs = self.repo.list_pipeline_runs(limit=10)
        snaps = self.repo.list_recorded_snapshots(limit=25)
        benches = self.repo.list_benchmarks(limit=5)
        schemas = self.repo.list_schema_history(limit=10)
        return {
            **runtime,
            "recorded_runs": len(runs),
            "recorded_snapshots": len(snaps),
            "recorded_benchmarks": len(benches),
            "recorded_schema_evolutions": len(schemas),
            "latest_run": runs[0] if runs else None,
            "latest_benchmark": benches[0] if benches else None,
        }

    def validate(self, *, stop_after: bool = True) -> dict[str, Any]:
        """Validate SparkSession startup, BareLocalFileSystem, and Iceberg catalog."""
        runtime = inspect_spark_runtime_status(self.config)
        if not runtime["ready"]:
            return {
                "valid": False,
                "runtime": runtime,
                "error": "Spark/Iceberg prerequisites incomplete.",
            }
        try:
            spark, paths, session_info = get_or_create_spark_session(self.config)
            mgr = IcebergCatalogManager(spark, self.config)
            mgr.ensure_core_tables()
            tables = mgr.list_tables()
            probe = spark.sql("SELECT 1 AS ok").collect()[0]["ok"]
            return {
                "valid": bool(session_info["selected_bare_local_fs"] and probe == 1),
                "runtime": runtime,
                "session": {**session_info, "spark_version": spark.version},
                "warehouse_uri": paths.warehouse_uri,
                "table_count": len(tables),
                "tables": [t["table_name"] for t in tables],
            }
        finally:
            if stop_after:
                stop_active_spark_session()

    # ------------------------------------------------------------------
    # BATCH PIPELINES & LINEAGE
    # ------------------------------------------------------------------
    def run_batch(
        self,
        *,
        reconcile_duckdb: bool = True,
        customers_csv: Path | None = None,
        orders_csv: Path | None = None,
        enforce_quality_gate: bool = True,
        stop_after: bool = True,
    ) -> dict[str, Any]:
        """Execute Bronze->Silver->Gold Spark batch pipelines, reconcile, and record lineage."""
        cat = self.config.spark_config.iceberg.catalog_name
        try:
            cust_res = self.pipelines.run_customers_ingestion(
                source_csv=customers_csv,
                enforce_quality_gate=enforce_quality_gate,
            )
            ord_res = self.pipelines.run_orders_ingestion(
                source_csv=orders_csv,
                enforce_quality_gate=enforce_quality_gate,
            )
            gold_res = self.pipelines.run_daily_revenue_mart(
                reconcile_duckdb=reconcile_duckdb,
            )
            spark, _, session_info = get_or_create_spark_session(self.config)
            sync_all_table_snapshots(spark, self.config)
            lineage_records = self.lineage.record_batch_lineage(
                spark=spark,
                catalog_name=cat,
                customers_result=cust_res,
                orders_result=ord_res,
                gold_result=gold_res,
                customers_csv=customers_csv,
                orders_csv=orders_csv,
            )
            return {
                "status": (
                    "SUCCESS"
                    if all(
                        r["status"] == "SUCCESS" for r in (cust_res, ord_res, gold_res)
                    )
                    else "FAILED"
                ),
                "session": session_info,
                "customers": cust_res,
                "orders": ord_res,
                "daily_revenue": gold_res,
                "lineage_versions_recorded": len(lineage_records),
                "lineage_records": lineage_records,
            }
        finally:
            if stop_after:
                stop_active_spark_session()

    def reconcile(self, *, stop_after: bool = True) -> dict[str, Any]:
        """Run DuckDB vs Spark Gold table reconciliation independently."""
        try:
            return self.pipelines.reconcile_with_duckdb()
        finally:
            if stop_after:
                stop_active_spark_session()

    # ------------------------------------------------------------------
    # ICEBERG CATALOG, SNAPSHOTS, TIME TRAVEL & SCHEMA EVOLUTION
    # ------------------------------------------------------------------
    def _normalize_table_fqn(self, table: str) -> str:
        cat = self.config.spark_config.iceberg.catalog_name
        if table in ICEBERG_TABLES:
            return f"{cat}.{table}"
        if table.startswith(f"{cat}."):
            return table
        if table.count(".") == 1:
            return f"{cat}.{table}"
        return table

    def list_tables(self, *, stop_after: bool = True) -> list[dict[str, Any]]:
        """List Iceberg tables in the lakehouse catalog along with snapshot counts."""
        try:
            spark, _, _ = get_or_create_spark_session(self.config)
            mgr = IcebergCatalogManager(spark, self.config)
            mgr.ensure_core_tables()
            return mgr.list_tables()
        finally:
            if stop_after:
                stop_active_spark_session()

    def list_snapshots(
        self,
        table: str,
        *,
        limit: int = 20,
        stop_after: bool = True,
    ) -> list[dict[str, Any]]:
        """List live Iceberg snapshots for a table and refresh SQLite observations."""
        fqn = self._normalize_table_fqn(table)
        try:
            spark, _, _ = get_or_create_spark_session(self.config)
            snaps = list_table_snapshots(spark, fqn, limit=limit)
            exec_prov = (
                self.config.anomaly_config.provenance.execution_observation_provenance.value
            )
            biz_prov = self.config.anomaly_config.provenance.business_data_provenance.value
            if snaps:
                self.repo.record_snapshot_observations(
                    table_name=fqn,
                    snapshots=snaps,
                    execution_provenance=exec_prov,
                    business_data_provenance=biz_prov,
                )
            return snaps
        finally:
            if stop_after:
                stop_active_spark_session()

    def time_travel(
        self,
        table: str,
        snapshot_id: str,
        *,
        limit: int = 20,
        stop_after: bool = True,
    ) -> dict[str, Any]:
        """Query an Iceberg table as of a historical snapshot ID."""
        fqn = self._normalize_table_fqn(table)
        try:
            spark, _, _ = get_or_create_spark_session(self.config)
            return query_snapshot_time_travel(spark, fqn, snapshot_id, limit=limit)
        finally:
            if stop_after:
                stop_active_spark_session()

    def evolve_schema(
        self,
        table: str,
        *,
        column_name: str,
        column_type: str = "STRING",
        stop_after: bool = True,
    ) -> dict[str, Any]:
        """Safely add a nullable column to an Iceberg table and log schema history."""
        fqn = self._normalize_table_fqn(table)
        try:
            spark, _, _ = get_or_create_spark_session(self.config)
            IcebergCatalogManager(spark, self.config).ensure_core_tables()
            return evolve_add_nullable_column(
                spark,
                self.config,
                table_fqn=fqn,
                column_name=column_name,
                column_type=column_type,
            )
        finally:
            if stop_after:
                stop_active_spark_session()

    def maintenance_preview(self, table: str, *, stop_after: bool = True) -> dict[str, Any]:
        """Inspect file counts and retention eligibility without destructive expiration."""
        fqn = self._normalize_table_fqn(table)
        try:
            spark, _, _ = get_or_create_spark_session(self.config)
            return inspect_table_maintenance_preview(spark, fqn)
        finally:
            if stop_after:
                stop_active_spark_session()

    # ------------------------------------------------------------------
    # SCALE DATA GENERATION & BENCHMARKING
    # ------------------------------------------------------------------
    def generate_scale_data(
        self,
        *,
        orders_count: int | None = None,
        seed: int | None = None,
        allow_custom_size: bool = False,
    ) -> dict[str, Any]:
        """Generate bounded synthetic scale Parquet files under data/spark_benchmarks/."""
        return generate_scale_benchmark_dataset(
            self.config,
            num_orders=orders_count,
            seed=seed,
            allow_custom_size=allow_custom_size,
        )

    def run_benchmark(
        self,
        *,
        orders_count: int | None = None,
        seed: int | None = None,
        trials: int | None = None,
        warmup: int | None = None,
        allow_custom_size: bool = False,
        stop_after: bool = True,
    ) -> dict[str, Any]:
        """Run reproducible DuckDB vs Spark + Iceberg Gold aggregation benchmark."""
        try:
            return run_duckdb_vs_spark_benchmark(
                self.config,
                orders_count=orders_count,
                seed=seed,
                trials=trials,
                warmup=warmup,
                allow_custom_size=allow_custom_size,
            )
        finally:
            if stop_after:
                stop_active_spark_session()

    def latest_benchmark_report(self) -> dict[str, Any] | None:
        """Read latest cached benchmark report or SQLite record without starting Spark."""
        paths = resolve_spark_paths(self.config)
        latest_json = paths.benchmark_reports_dir / "latest_benchmark.json"
        if latest_json.is_file():
            try:
                return json.loads(latest_json.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                pass
        benches = self.repo.list_benchmarks(limit=1)
        if not benches:
            return None
        row = benches[0]
        details = row.get("details", {})
        return {
            "benchmark_id": row["benchmark_id"],
            "orders_count": row["orders_count"],
            "scale_tier_orders": row["orders_count"],
            "duckdb_median_s": row["duckdb_median_seconds"],
            "spark_median_s": row["spark_median_seconds"],
            "faster_engine": details.get(
                "faster_engine",
                "DuckDB"
                if row["duckdb_median_seconds"] <= row["spark_median_seconds"]
                else "Spark",
            ),
            "reconciliation_passed": bool(row["reconciliation_passed"]),
            "peak_python_rss_mb": row.get("peak_python_rss_mb"),
            "timestamp": row["created_timestamp"],
            "details": details,
        }
