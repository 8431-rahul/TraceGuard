"""Chaos Lab Phase 5 end-to-end fault detection and deterministic recovery scenarios."""

from __future__ import annotations

from dataclasses import dataclass

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.registry import compute_file_fingerprint
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.repository import IncidentRecord, MetadataRepository, PipelineRunRecord
from traceguard.pipelines.runner import run_all_pipelines
from traceguard.recovery.models import (
    ExecutionStatus,
    IncidentRecoveryState,
    PlanStatus,
    ReconciliationStatus,
    RecoveryAction,
)
from traceguard.recovery.service import RecoveryService
from traceguard.storage.parquet_io import read_parquet, write_parquet


@dataclass(frozen=True)
class ChaosRecoveryOutcome:
    """Verification summary of a Chaos Lab fault-to-recovery scenario."""

    scenario_name: str
    incident_id: str
    action_attempted: str
    plan_status: str
    dry_run_mode: str
    execution_status: str | None
    reconciliation_status: str | None
    final_incident_recovery_state: str
    recovered: bool


def execute_chaos_fault_recovery_scenario(
    config: TraceGuardConfig,
    *,
    scenario: str,
) -> ChaosRecoveryOutcome:
    """Run one isolated Chaos Lab scenario: fault -> incident -> plan -> dry-run -> recovery."""
    meta_repo = MetadataRepository(config.storage.metadata_db)
    lineage_repo = LineageMetadataRepository(config.storage.metadata_db)
    svc = RecoveryService(config)

    # Ensure a clean baseline exists first (with archived valid Silver/Gold artifacts)
    baseline_runs = run_all_pipelines(config=config)
    for ds_id, active_p in [
        ("silver.customers", config.storage.silver_dir / "customers.parquet"),
        ("silver.orders", config.storage.silver_dir / "orders.parquet"),
        ("gold.daily_revenue", config.storage.gold_dir / "daily_revenue.parquet"),
    ]:
        lv = lineage_repo.get_latest_valid_version(ds_id)
        if lv and active_p.is_file():
            svc.executor.backup_mgr.archive_valid_version_snapshot(
                execution_id=None,
                dataset_id=ds_id,
                version_id=str(lv["dataset_version_id"]),
                file_path=active_p,
            )
    _ = baseline_runs

    action = RecoveryAction.REPLAY_FROM_RAW
    target_ds: str | None = None
    target_ver: str | None = None
    fault_target = "orders_ingestion"

    if scenario in {"duplicate_burst", "null_spike", "schema_drift", "volume_drop"}:
        fault_target = "customers_ingestion" if scenario == "null_spike" else "orders_ingestion"
        run_all_pipelines(config=config, fault=scenario, fault_target=fault_target)
        inc = next(
            i for i in meta_repo.list_incidents(limit=20) if i["pipeline_name"] == fault_target
        )
        inc_id = str(inc["incident_id"])
    elif scenario == "upstream_dependency_failure":
        run_all_pipelines(config=config, fault="duplicate_burst", fault_target="orders_ingestion")
        inc = next(
            i
            for i in meta_repo.list_incidents(limit=20)
            if i["pipeline_name"] == "daily_revenue_mart"
            and i["incident_type"] == "DEPENDENCY_BLOCKED"
        )
        inc_id = str(inc["incident_id"])
        # Recover upstream first via raw replay so downstream can be reprocessed cleanly
        up_inc = next(
            i
            for i in meta_repo.list_incidents(limit=20)
            if i["pipeline_name"] == "orders_ingestion"
        )
        up_plan = svc.create_plan(
            incident_id=str(up_inc["incident_id"]),
            action=RecoveryAction.REPLAY_FROM_RAW,
            operator_label="chaos_verifier",
        )
        svc.run_dry_run(up_plan.plan_id, operator_label="chaos_verifier")
        svc.approve_plan(
            up_plan.plan_id,
            operator_label="chaos_verifier",
            approval_phrase=f"APPROVE PLAN {up_plan.plan_id}",
        )
        svc.execute_plan(up_plan.plan_id, operator_label="chaos_verifier")
        action = RecoveryAction.REPROCESS_DOWNSTREAM
    elif scenario == "failed_downstream_pipeline":
        meta_repo.create_pipeline_run(
            PipelineRunRecord(
                run_id="run-chaos-down-fail",
                pipeline_name="daily_revenue_mart",
                execution_status="FAILED",
                start_timestamp="2026-12-12T00:00:00Z",
                end_timestamp="2026-12-12T00:00:01Z",
                execution_duration=0.2,
                error_message="Simulated transient Gold compute failure.",
            )
        )
        inc_id = "inc-chaos-down-fail"
        meta_repo.create_incident(
            IncidentRecord(
                incident_id=inc_id,
                pipeline_name="daily_revenue_mart",
                run_id="run-chaos-down-fail",
                incident_type="EXECUTION_FAILURE",
                severity="CRITICAL",
                description="Downstream Gold mart compute failure.",
                observed_at="2026-12-12T00:00:02Z",
                incident_status="OPEN",
            )
        )
        action = RecoveryAction.RETRY_PIPELINE
    elif scenario == "dataset_output_corruption":
        gold_path = config.storage.gold_dir / "daily_revenue.parquet"
        valid_ver = lineage_repo.get_latest_valid_version("gold.daily_revenue")
        assert valid_ver is not None
        target_ver = str(valid_ver["dataset_version_id"])
        target_ds = "gold.daily_revenue"
        # Corrupt active Gold output file on disk deliberately (zero rows / tampered values)
        corrupted = read_parquet(gold_path).iloc[:0].copy()
        write_parquet(corrupted, gold_path)
        meta_repo.create_pipeline_run(
            PipelineRunRecord(
                run_id="run-chaos-gold-corrupt",
                pipeline_name="daily_revenue_mart",
                execution_status="FAILED",
                start_timestamp="2026-12-12T00:01:00Z",
                error_message="Corrupted Gold output detected (0 rows).",
            )
        )
        inc_id = "inc-chaos-gold-corrupt"
        meta_repo.create_incident(
            IncidentRecord(
                incident_id=inc_id,
                pipeline_name="daily_revenue_mart",
                run_id="run-chaos-gold-corrupt",
                incident_type="DATA_CORRUPTION",
                severity="CRITICAL",
                description="Gold daily_revenue Parquet corrupted on disk.",
                observed_at="2026-12-12T00:01:02Z",
                incident_status="OPEN",
            )
        )
        action = RecoveryAction.RESTORE_PREVIOUS_VALID_VERSION
    else:
        raise ValueError(f"Unsupported chaos recovery scenario: {scenario}")

    plan = svc.create_plan(
        incident_id=inc_id,
        action=action,
        target_dataset_id=target_ds,
        target_restore_version_id=target_ver,
        operator_label="chaos_verifier",
    )
    dry = svc.run_dry_run(plan.plan_id, operator_label="chaos_verifier")

    # Verify dry run never fixed files prematurely
    if scenario == "dataset_output_corruption":
        assert (
            compute_file_fingerprint(config.storage.gold_dir / "daily_revenue.parquet")
            != (valid_ver["content_fingerprint"])
        )

    exec_status: str | None = None
    reconcile_status: str | None = None
    recovered = False
    if plan.plan_status == PlanStatus.DRAFT:
        svc.approve_plan(
            plan.plan_id,
            operator_label="chaos_verifier",
            approval_phrase=f"APPROVE PLAN {plan.plan_id}",
        )
        ex = svc.execute_plan(plan.plan_id, operator_label="chaos_verifier")
        exec_status = ex.execution_status.value
        reconcile_status = ex.reconciliation_status.value
        recovered = (
            ex.execution_status == ExecutionStatus.COMPLETED
            and ex.reconciliation_status
            in {
                ReconciliationStatus.VALIDATED,
                ReconciliationStatus.PARTIAL,
            }
        )

    final_inc = next(i for i in meta_repo.list_incidents(limit=50) if i["incident_id"] == inc_id)
    final_state = str(final_inc.get("recovery_state") or IncidentRecoveryState.OPEN.value)
    return ChaosRecoveryOutcome(
        scenario_name=scenario,
        incident_id=inc_id,
        action_attempted=action.value,
        plan_status=svc.repo.get_plan(plan.plan_id).plan_status.value,  # type: ignore[union-attr]
        dry_run_mode=dry.mode,
        execution_status=exec_status,
        reconciliation_status=reconcile_status,
        final_incident_recovery_state=final_state,
        recovered=recovered,
    )
