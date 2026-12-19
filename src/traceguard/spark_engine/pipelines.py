"""Independently callable Spark batch pipelines & DuckDB reconciliation engine."""

from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path
from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.quality.engine import DataQualityEngine
from traceguard.spark_engine.iceberg_catalog import IcebergCatalogManager
from traceguard.spark_engine.metrics import SparkMetadataRepository, get_process_rss_mb, utc_now_iso
from traceguard.spark_engine.reader import (
    read_iceberg_table,
    read_raw_customers_csv,
    read_raw_orders_csv,
)
from traceguard.spark_engine.session import get_or_create_spark_session
from traceguard.spark_engine.snapshots import list_table_snapshots
from traceguard.spark_engine.transforms import (
    build_bronze_customers_df,
    build_bronze_orders_df,
    build_gold_daily_revenue,
    clean_and_split_customers,
    clean_and_split_orders,
)
from traceguard.spark_engine.writer import write_iceberg_overwrite_data, write_quarantine_parquet
from traceguard.storage.parquet_io import compute_daily_revenue_mart_duckdb


def _spark_schema_fingerprint(df: Any) -> str:
    payload = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
    return hashlib.sha256(json.dumps(payload).encode("utf-8")).hexdigest()[:16]


class SparkPipelineRunner:
    """Executes Bronze/Silver/Gold Spark + Iceberg jobs cleanly without touching Phase 1."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.repo = SparkMetadataRepository(config.storage.metadata_db)

    def _current_snapshot_id(self, spark: Any, table_fqn: str) -> str | None:
        snaps = list_table_snapshots(spark, table_fqn, limit=1)
        return snaps[0]["snapshot_id"] if snaps else None

    def _sync_snapshots_to_repo(
        self,
        spark: Any,
        *,
        table_fqn: str,
        schema_fp: str | None,
        exec_prov: str,
        biz_prov: str,
    ) -> str | None:
        formatted = list_table_snapshots(spark, table_fqn)
        if formatted:
            self.repo.record_snapshot_observations(
                table_name=table_fqn,
                snapshots=formatted,
                execution_provenance=exec_prov,
                business_data_provenance=biz_prov,
                schema_fingerprint=schema_fp,
            )
        return formatted[0]["snapshot_id"] if formatted else None

    def run_customers_ingestion(
        self,
        *,
        source_csv: Path | None = None,
        enforce_quality_gate: bool = True,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        started_iso = utc_now_iso()
        spark, paths, _ = get_or_create_spark_session(self.config)
        mgr = IcebergCatalogManager(spark, self.config)
        mgr.ensure_core_tables()

        cat = self.config.spark_config.iceberg.catalog_name
        bronze_tbl = f"{cat}.bronze.customers"
        silver_tbl = f"{cat}.silver.customers"

        exec_prov = self.config.anomaly_config.provenance.execution_observation_provenance.value
        biz_prov = self.config.anomaly_config.provenance.business_data_provenance.value

        csv_path = source_csv or (self.config.storage.raw_dir / "customers.csv")
        raw_df = read_raw_customers_csv(spark, csv_path)
        bronze_df = build_bronze_customers_df(
            raw_df, execution_provenance=exec_prov, business_data_provenance=biz_prov
        )
        bronze_cnt = write_iceberg_overwrite_data(bronze_df, bronze_tbl)
        bronze_snap = self._sync_snapshots_to_repo(
            spark,
            table_fqn=bronze_tbl,
            schema_fp=_spark_schema_fingerprint(bronze_df),
            exec_prov=exec_prov,
            biz_prov=biz_prov,
        )

        rules = self.config.quality_config.datasets["customers"]
        silver_df, invalid_df, q_summary = clean_and_split_customers(raw_df, rules=rules)
        quarantine_cnt = write_quarantine_parquet(
            invalid_df, paths.quarantine_dir / "customers_quarantine"
        )

        silver_cnt = 0
        silver_snap: str | None = None
        if q_summary["quality_status"] == "PASS" or not enforce_quality_gate:
            silver_cnt = write_iceberg_overwrite_data(silver_df, silver_tbl)
            silver_snap = self._sync_snapshots_to_repo(
                spark,
                table_fqn=silver_tbl,
                schema_fp=_spark_schema_fingerprint(silver_df),
                exec_prov=exec_prov,
                biz_prov=biz_prov,
            )

        dur_s = round(time.perf_counter() - t0, 3)
        status = (
            "FAILED"
            if (enforce_quality_gate and q_summary["quality_status"] == "FAIL")
            else "SUCCESS"
        )
        run_id = self.repo.record_pipeline_run(
            pipeline_name="spark_customers_ingestion",
            execution_status=status,
            spark_version=spark.version,
            iceberg_version=self.config.spark_config.iceberg.iceberg_version,
            master_mode=spark.sparkContext.master,
            records_read=q_summary["records_read"],
            records_written=silver_cnt,
            invalid_records=quarantine_cnt,
            duration_seconds=dur_s,
            target_table=silver_tbl,
            snapshot_id=silver_snap or bronze_snap,
            schema_fingerprint=_spark_schema_fingerprint(silver_df),
            reconciliation_status="NOT_RUN",
            execution_provenance=exec_prov,
            business_data_provenance=biz_prov,
            details={
                "source_csv": str(csv_path),
                "bronze_table": bronze_tbl,
                "bronze_snapshot_id": bronze_snap,
                "bronze_count": bronze_cnt,
                "quality_summary": q_summary,
                "peak_python_rss_mb": get_process_rss_mb(),
            },
            started_timestamp=started_iso,
        )
        return {
            "spark_run_id": run_id,
            "pipeline_name": "spark_customers_ingestion",
            "status": status,
            "bronze_table": bronze_tbl,
            "silver_table": silver_tbl,
            "bronze_count": bronze_cnt,
            "silver_count": silver_cnt,
            "quarantine_count": quarantine_cnt,
            "bronze_snapshot_id": bronze_snap,
            "silver_snapshot_id": silver_snap,
            "quality_summary": q_summary,
            "duration_seconds": dur_s,
        }

    def run_orders_ingestion(
        self,
        *,
        source_csv: Path | None = None,
        enforce_quality_gate: bool = True,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        started_iso = utc_now_iso()
        spark, paths, _ = get_or_create_spark_session(self.config)
        mgr = IcebergCatalogManager(spark, self.config)
        mgr.ensure_core_tables()

        cat = self.config.spark_config.iceberg.catalog_name
        bronze_tbl = f"{cat}.bronze.orders"
        silver_cust_tbl = f"{cat}.silver.customers"
        silver_tbl = f"{cat}.silver.orders"

        exec_prov = self.config.anomaly_config.provenance.execution_observation_provenance.value
        biz_prov = self.config.anomaly_config.provenance.business_data_provenance.value

        csv_path = source_csv or (self.config.storage.raw_dir / "orders.csv")
        raw_df = read_raw_orders_csv(spark, csv_path)
        bronze_df = build_bronze_orders_df(
            raw_df, execution_provenance=exec_prov, business_data_provenance=biz_prov
        )
        bronze_cnt = write_iceberg_overwrite_data(bronze_df, bronze_tbl)
        bronze_snap = self._sync_snapshots_to_repo(
            spark,
            table_fqn=bronze_tbl,
            schema_fp=_spark_schema_fingerprint(bronze_df),
            exec_prov=exec_prov,
            biz_prov=biz_prov,
        )

        cust_silver_df = (
            read_iceberg_table(spark, silver_cust_tbl)
            if mgr.table_exists(silver_cust_tbl)
            else None
        )
        if cust_silver_df is not None and cust_silver_df.count() == 0:
            cust_silver_df = None

        rules = self.config.quality_config.datasets["orders"]
        silver_df, invalid_df, q_summary = clean_and_split_orders(
            raw_df, rules=rules, valid_customers_df=cust_silver_df
        )
        quarantine_cnt = write_quarantine_parquet(
            invalid_df, paths.quarantine_dir / "orders_quarantine"
        )

        silver_cnt = 0
        silver_snap: str | None = None
        if q_summary["quality_status"] == "PASS" or not enforce_quality_gate:
            silver_cnt = write_iceberg_overwrite_data(silver_df, silver_tbl)
            silver_snap = self._sync_snapshots_to_repo(
                spark,
                table_fqn=silver_tbl,
                schema_fp=_spark_schema_fingerprint(silver_df),
                exec_prov=exec_prov,
                biz_prov=biz_prov,
            )

        dur_s = round(time.perf_counter() - t0, 3)
        status = (
            "FAILED"
            if (enforce_quality_gate and q_summary["quality_status"] == "FAIL")
            else "SUCCESS"
        )
        run_id = self.repo.record_pipeline_run(
            pipeline_name="spark_orders_ingestion",
            execution_status=status,
            spark_version=spark.version,
            iceberg_version=self.config.spark_config.iceberg.iceberg_version,
            master_mode=spark.sparkContext.master,
            records_read=q_summary["records_read"],
            records_written=silver_cnt,
            invalid_records=quarantine_cnt,
            duration_seconds=dur_s,
            target_table=silver_tbl,
            snapshot_id=silver_snap or bronze_snap,
            schema_fingerprint=_spark_schema_fingerprint(silver_df),
            reconciliation_status="NOT_RUN",
            execution_provenance=exec_prov,
            business_data_provenance=biz_prov,
            details={
                "source_csv": str(csv_path),
                "bronze_table": bronze_tbl,
                "bronze_snapshot_id": bronze_snap,
                "bronze_count": bronze_cnt,
                "quality_summary": q_summary,
                "peak_python_rss_mb": get_process_rss_mb(),
            },
            started_timestamp=started_iso,
        )
        return {
            "spark_run_id": run_id,
            "pipeline_name": "spark_orders_ingestion",
            "status": status,
            "bronze_table": bronze_tbl,
            "silver_table": silver_tbl,
            "bronze_count": bronze_cnt,
            "silver_count": silver_cnt,
            "quarantine_count": quarantine_cnt,
            "bronze_snapshot_id": bronze_snap,
            "silver_snapshot_id": silver_snap,
            "quality_summary": q_summary,
            "duration_seconds": dur_s,
        }

    def run_daily_revenue_mart(
        self,
        *,
        reconcile_duckdb: bool = True,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        started_iso = utc_now_iso()
        spark, _, _ = get_or_create_spark_session(self.config)
        mgr = IcebergCatalogManager(spark, self.config)
        mgr.ensure_core_tables()

        cat = self.config.spark_config.iceberg.catalog_name
        silver_cust_tbl = f"{cat}.silver.customers"
        silver_ord_tbl = f"{cat}.silver.orders"
        gold_tbl = f"{cat}.gold.daily_revenue"

        exec_prov = self.config.anomaly_config.provenance.execution_observation_provenance.value
        biz_prov = self.config.anomaly_config.provenance.business_data_provenance.value

        silver_cust = read_iceberg_table(spark, silver_cust_tbl)
        silver_ord = read_iceberg_table(spark, silver_ord_tbl)
        orders_read = silver_ord.count()

        gold_df = build_gold_daily_revenue(silver_cust, silver_ord)
        # Validate Gold mart with existing Phase 1 DataQualityEngine for rule parity
        gold_pd = gold_df.toPandas()
        gold_rules = self.config.quality_config.datasets["daily_revenue"]
        q_report, _, _ = DataQualityEngine().evaluate(gold_pd, "daily_revenue", gold_rules)

        gold_cnt = 0
        gold_snap: str | None = None
        if q_report.overall_status.value != "FAIL":
            gold_cnt = write_iceberg_overwrite_data(gold_df, gold_tbl)
            gold_snap = self._sync_snapshots_to_repo(
                spark,
                table_fqn=gold_tbl,
                schema_fp=_spark_schema_fingerprint(gold_df),
                exec_prov=exec_prov,
                biz_prov=biz_prov,
            )

        reconcile_res: dict[str, Any] = {"status": "NOT_RUN", "passed": True}
        if reconcile_duckdb and gold_cnt > 0:
            reconcile_res = self.reconcile_with_duckdb()

        dur_s = round(time.perf_counter() - t0, 3)
        status = "FAILED" if q_report.overall_status.value == "FAIL" else "SUCCESS"
        run_id = self.repo.record_pipeline_run(
            pipeline_name="spark_daily_revenue_mart",
            execution_status=status,
            spark_version=spark.version,
            iceberg_version=self.config.spark_config.iceberg.iceberg_version,
            master_mode=spark.sparkContext.master,
            records_read=orders_read,
            records_written=gold_cnt,
            invalid_records=0,
            duration_seconds=dur_s,
            target_table=gold_tbl,
            snapshot_id=gold_snap,
            schema_fingerprint=_spark_schema_fingerprint(gold_df),
            reconciliation_status=str(reconcile_res.get("status", "NOT_RUN")),
            execution_provenance=exec_prov,
            business_data_provenance=biz_prov,
            details={
                "inputs": [silver_cust_tbl, silver_ord_tbl],
                "quality_overall": q_report.overall_status.value,
                "reconciliation": reconcile_res,
                "peak_python_rss_mb": get_process_rss_mb(),
            },
            started_timestamp=started_iso,
        )
        return {
            "spark_run_id": run_id,
            "pipeline_name": "spark_daily_revenue_mart",
            "status": status,
            "gold_table": gold_tbl,
            "gold_count": gold_cnt,
            "gold_snapshot_id": gold_snap,
            "quality_status": q_report.overall_status.value,
            "reconciliation": reconcile_res,
            "duration_seconds": dur_s,
        }

    def reconcile_with_duckdb(
        self,
        *,
        customers_silver_parquet: Path | None = None,
        orders_silver_parquet: Path | None = None,
        gold_table: str | None = None,
    ) -> dict[str, Any]:
        """Compare Spark Gold Iceberg outputs against Phase 1 DuckDB Gold calculation."""
        spark, _, _ = get_or_create_spark_session(self.config)
        cat = self.config.spark_config.iceberg.catalog_name
        tbl = gold_table or f"{cat}.gold.daily_revenue"
        cust_pq = customers_silver_parquet or (self.config.storage.silver_dir / "customers.parquet")
        ord_pq = orders_silver_parquet or (self.config.storage.silver_dir / "orders.parquet")

        exec_prov = self.config.anomaly_config.provenance.execution_observation_provenance.value
        biz_prov = self.config.anomaly_config.provenance.business_data_provenance.value

        if not cust_pq.is_file() or not ord_pq.is_file():
            return {
                "status": "SKIPPED_NO_PHASE1_SILVER_PARQUET",
                "passed": False,
                "reason": "Phase 1 Silver Parquet datasets missing for DuckDB comparison.",
                "execution_provenance": exec_prov,
                "business_data_provenance": biz_prov,
            }

        duck_df = compute_daily_revenue_mart_duckdb(cust_pq, ord_pq).copy()
        spark_df = spark.table(tbl).toPandas().copy()

        duck_df["order_date"] = duck_df["order_date"].astype(str).str[:10]
        spark_df["order_date"] = spark_df["order_date"].astype(str).str[:10]
        duck_df = duck_df.sort_values("order_date").reset_index(drop=True)
        spark_df = spark_df.sort_values("order_date").reset_index(drop=True)

        rev_tol = self.config.spark_config.benchmark.revenue_tolerance
        aov_tol = self.config.spark_config.benchmark.aov_tolerance

        duck_rev = round(float(duck_df["daily_revenue"].sum()), 2) if not duck_df.empty else 0.0
        spark_rev = round(float(spark_df["daily_revenue"].sum()), 2) if not spark_df.empty else 0.0
        duck_tx = int(duck_df["transaction_count"].sum()) if not duck_df.empty else 0
        spark_tx = int(spark_df["transaction_count"].sum()) if not spark_df.empty else 0
        duck_cust = int(duck_df["total_customers"].sum()) if not duck_df.empty else 0
        spark_cust = int(spark_df["total_customers"].sum()) if not spark_df.empty else 0

        dates_match = set(duck_df["order_date"]) == set(spark_df["order_date"])
        rows_match = len(duck_df) == len(spark_df)
        max_rev_diff = 0.0
        max_aov_diff = 0.0
        tx_match = duck_tx == spark_tx
        cust_match = duck_cust == spark_cust

        if dates_match and rows_match and not duck_df.empty:
            merged = duck_df.merge(spark_df, on="order_date", suffixes=("_duck", "_spark"))
            max_rev_diff = float(
                (merged["daily_revenue_duck"] - merged["daily_revenue_spark"]).abs().max()
            )
            max_aov_diff = float(
                (merged["average_order_value_duck"] - merged["average_order_value_spark"])
                .abs()
                .max()
            )
            tx_match = bool(
                (merged["transaction_count_duck"] == merged["transaction_count_spark"]).all()
            )
            cust_match = bool(
                (merged["total_customers_duck"] == merged["total_customers_spark"]).all()
            )

        passed = (
            rows_match
            and dates_match
            and tx_match
            and cust_match
            and abs(duck_rev - spark_rev) <= rev_tol
            and max_rev_diff <= rev_tol
            and max_aov_diff <= aov_tol
        )
        return {
            "status": "PASSED" if passed else "MISMATCH",
            "passed": passed,
            "duckdb_rows": len(duck_df),
            "spark_rows": len(spark_df),
            "duckdb_total_revenue": duck_rev,
            "spark_total_revenue": spark_rev,
            "duckdb_total_transactions": duck_tx,
            "spark_total_transactions": spark_tx,
            "max_daily_revenue_diff": round(max_rev_diff, 6),
            "max_aov_diff": round(max_aov_diff, 6),
            "revenue_tolerance": rev_tol,
            "aov_tolerance": aov_tol,
            "date_coverage_match": dates_match,
            "min_date": str(spark_df["order_date"].min()) if not spark_df.empty else None,
            "max_date": str(spark_df["order_date"].max()) if not spark_df.empty else None,
            "execution_provenance": exec_prov,
            "business_data_provenance": biz_prov,
        }
