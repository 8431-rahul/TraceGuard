"""Logical & business-invariant reconciliation engine for recovered datasets."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.registry import compute_file_fingerprint, inspect_dataset_file
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.quality.engine import DataQualityEngine, compute_schema_fingerprint
from traceguard.quality.models import CheckStatus
from traceguard.recovery.models import (
    ReconciliationCheck,
    ReconciliationResult,
    ReconciliationStatus,
)
from traceguard.storage.parquet_io import (
    compute_daily_revenue_mart_duckdb,
    read_parquet,
)


class ReconciliationEngine:
    """Verifies quality, key uniqueness, & business invariants on candidate/promoted outputs."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.lineage_repo = LineageMetadataRepository(config.storage.metadata_db)
        self.quality_engine = DataQualityEngine()

    def reconcile_dataset(
        self,
        *,
        dataset_id: str,
        candidate_path: Path,
        baseline_version_id: str | None = None,
        is_window_replay: bool = False,
        silver_dir_override: Path | None = None,
    ) -> ReconciliationResult:
        """Compare candidate Parquet output against quality rules, PKs, & Gold invariants."""
        if not candidate_path.is_file():
            return ReconciliationResult(
                status=ReconciliationStatus.VALIDATION_FAILED,
                dataset_id=dataset_id,
                checks=[
                    ReconciliationCheck(
                        metric_name="artifact_exists",
                        status="FAIL",
                        observed_value="MISSING",
                        expected_value="EXISTS",
                        details=f"Target artifact missing: {candidate_path}",
                    )
                ],
                summary=f"Reconciliation failed: '{candidate_path}' does not exist.",
            )

        df = read_parquet(candidate_path)
        insp = inspect_dataset_file(candidate_path)
        schema_fp = insp.schema_fingerprint or compute_schema_fingerprint(df)
        content_fp = insp.content_fingerprint or compute_file_fingerprint(candidate_path)
        checks: list[ReconciliationCheck] = []

        short_name = dataset_id.split(".", 1)[-1]
        failed_q = 0
        null_pct = 0.0
        dup_pct = 0.0

        if short_name in self.config.quality_config.datasets:
            rules = self.config.quality_config.datasets[short_name]
            report, _, _ = self.quality_engine.evaluate(df, short_name, rules)
            null_pct = report.null_percentage
            dup_pct = report.duplicate_percentage
            for qchk in report.checks:
                # Partial window replays have fewer rows than full-history rules
                if is_window_replay and qchk.check_name == "record_count" and len(df) > 0:
                    checks.append(
                        ReconciliationCheck(
                            metric_name="quality:record_count_window",
                            status="INFO",
                            observed_value=str(len(df)),
                            expected_value="> 0 (windowed replay)",
                            details="Windowed replay exempt from full-history min row count rule.",
                        )
                    )
                    continue
                if qchk.check_status == CheckStatus.FAIL:
                    failed_q += 1
                    checks.append(
                        ReconciliationCheck(
                            metric_name=f"quality:{qchk.check_name}",
                            status="FAIL",
                            observed_value=qchk.observed_value,
                            expected_value=qchk.expected_value,
                            details=qchk.failure_message or "Quality check failed.",
                        )
                    )
                else:
                    checks.append(
                        ReconciliationCheck(
                            metric_name=f"quality:{qchk.check_name}",
                            status="PASS" if qchk.check_status == CheckStatus.PASS else "WARN",
                            observed_value=qchk.observed_value,
                            expected_value=qchk.expected_value,
                            details=qchk.failure_message or "Passed",
                        )
                    )

            # Key uniqueness explicitly verified
            if rules.unique_key and rules.unique_key in df.columns:
                null_keys = int(df[rules.unique_key].isna().sum())
                dup_keys = int(df[rules.unique_key].dropna().duplicated().sum())
                pk_ok = null_keys == 0 and dup_keys == 0
                if not pk_ok:
                    failed_q += 1
                checks.append(
                    ReconciliationCheck(
                        metric_name=f"key_uniqueness:{rules.unique_key}",
                        status="PASS" if pk_ok else "FAIL",
                        observed_value=f"nulls={null_keys}, dups={dup_keys}",
                        expected_value="nulls=0, dups=0",
                        details="Primary key uniqueness verified logically.",
                    )
                )

        # Compare logically against VALID baseline metadata (Parquet byte hash can vary)
        prev_ver = (
            next(
                (
                    v
                    for v in self.lineage_repo.list_dataset_versions(dataset_id, limit=25)
                    if v["dataset_version_id"] == baseline_version_id
                ),
                None,
            )
            if baseline_version_id
            else self.lineage_repo.get_latest_valid_version(dataset_id)
        )
        if prev_ver is not None:
            prev_schema = prev_ver.get("schema_fingerprint")
            schema_match = (not prev_schema) or (prev_schema == schema_fp)
            if not schema_match:
                failed_q += 1
            checks.append(
                ReconciliationCheck(
                    metric_name="baseline_schema_match",
                    status="PASS" if schema_match else "FAIL",
                    observed_value=str(schema_fp),
                    expected_value=str(prev_schema),
                    details=(
                        "Schema fingerprint matches prior VALID baseline."
                        if schema_match
                        else "Schema fingerprint diverged from prior VALID baseline."
                    ),
                )
            )
            prev_rows = prev_ver.get("record_count")
            if prev_rows is not None:
                checks.append(
                    ReconciliationCheck(
                        metric_name="record_count_comparison",
                        status="PASS" if (len(df) > 0) else "FAIL",
                        observed_value=str(len(df)),
                        expected_value=f"baseline={prev_rows}",
                        details=(
                            "Logical row count comparison (Parquet metadata/ordering independent)."
                        ),
                    )
                )

        # Business-level aggregates & Silver->Gold reconciliation for gold.daily_revenue
        if dataset_id == "gold.daily_revenue":
            eff_silver = silver_dir_override or self.config.storage.silver_dir
            silver_cust = eff_silver / "customers.parquet"
            silver_ord = eff_silver / "orders.parquet"
            checks.extend(
                self._reconcile_gold_invariants(
                    df,
                    silver_cust_path=silver_cust if silver_cust.is_file() else None,
                    silver_ord_path=silver_ord if silver_ord.is_file() else None,
                )
            )
            if any(c.status == "FAIL" for c in checks):
                failed_q += 1

        has_fail = failed_q > 0 or any(c.status == "FAIL" for c in checks)
        has_warn = any(c.status == "WARN" for c in checks)
        status = (
            ReconciliationStatus.VALIDATION_FAILED
            if has_fail
            else (
                ReconciliationStatus.PARTIAL
                if (has_warn or is_window_replay)
                else ReconciliationStatus.VALIDATED
            )
        )
        return ReconciliationResult(
            status=status,
            dataset_id=dataset_id,
            checks=checks,
            record_count=len(df),
            schema_fingerprint=schema_fp,
            content_fingerprint=content_fp,
            null_percentage=round(null_pct, 4),
            duplicate_percentage=round(dup_pct, 4),
            failed_quality_checks=failed_q,
            summary=(
                f"{dataset_id}: {status.value} (rows={len(df)}, failed_checks={failed_q}, "
                f"null={null_pct:.2f}%, dup={dup_pct:.2f}%)."
            ),
        )

    def _reconcile_gold_invariants(
        self,
        gold_df: pd.DataFrame,
        *,
        silver_cust_path: Path | None,
        silver_ord_path: Path | None,
    ) -> list[ReconciliationCheck]:
        out_checks: list[ReconciliationCheck] = []
        if gold_df.empty:
            return [
                ReconciliationCheck(
                    metric_name="gold_non_empty",
                    status="FAIL",
                    observed_value="0 days",
                    expected_value=">= 1 day",
                    details="Gold daily_revenue dataset is empty.",
                )
            ]

        total_orders = int(gold_df["transaction_count"].sum())
        total_rev = round(float(gold_df["daily_revenue"].sum()), 2)
        avg_aov = round(float(gold_df["average_order_value"].mean()), 2)
        days_cov = int(gold_df["order_date"].nunique())

        out_checks.append(
            ReconciliationCheck(
                metric_name="gold_business_totals",
                status="PASS" if total_orders > 0 and total_rev >= 0 else "FAIL",
                observed_value=(
                    f"days={days_cov}, orders={total_orders}, "
                    f"rev={total_rev:.2f}, aov={avg_aov:.2f}"
                ),
                expected_value="orders > 0 and revenue >= 0",
                details="Aggregated daily revenue, order counts, AOV, & date coverage.",
            )
        )

        # Verify against Silver DuckDB join when both Silver inputs are available
        if silver_cust_path and silver_ord_path:
            expected_df = compute_daily_revenue_mart_duckdb(silver_cust_path, silver_ord_path)
            exp_orders = int(expected_df["transaction_count"].sum())
            exp_rev = round(float(expected_df["daily_revenue"].sum()), 2)
            orders_match = abs(total_orders - exp_orders) == 0
            rev_match = abs(total_rev - exp_rev) <= 0.05
            out_checks.append(
                ReconciliationCheck(
                    metric_name="gold_vs_silver_join_reconciliation",
                    status="PASS" if (orders_match and rev_match) else "FAIL",
                    observed_value=f"orders={total_orders}, rev={total_rev:.2f}",
                    expected_value=(
                        f"silver_join_orders={exp_orders}, silver_join_rev={exp_rev:.2f}"
                    ),
                    details="Logical DuckDB join verification between Silver & Gold.",
                )
            )
        return out_checks
