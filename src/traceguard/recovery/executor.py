"""Deterministic recovery execution engine with locks, staging, validation, & atomic swap."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.service import LineageService
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.repository import MetadataRepository
from traceguard.recovery.approval import ApprovalError, ApprovalManager
from traceguard.recovery.audit import RecoveryLockConflictError, RecoveryMetadataRepository
from traceguard.recovery.models import (
    ApprovalStatus,
    ExecutionStatus,
    IncidentRecoveryState,
    PlanStatus,
    PreconditionStatus,
    ReconciliationStatus,
    RecoveryAction,
    RecoveryExecutionRecord,
    RecoveryPlan,
    RecoveryStepResult,
)
from traceguard.recovery.preconditions import revalidate_plan_preconditions
from traceguard.recovery.reconciliation import ReconciliationEngine
from traceguard.recovery.registry import RecoveryNotSupportedError, get_registered_action
from traceguard.recovery.replay import HistoricalReplayEngine
from traceguard.recovery.restore import (
    BackupAndPromotionManager,
    BackupEntry,
    VersionRestoreService,
)
from traceguard.streaming.models import EventType
from traceguard.streaming.service import emit_traceguard_event


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


class RecoveryExecutionError(RuntimeError):
    """Raised when an execution violates approval, idempotency, or concurrency rules."""


class RecoveryExecutor:
    """Executes explicitly approved, hash-verified recovery plans via registered handlers."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.config.storage.ensure_directories()
        self.meta_repo = MetadataRepository(config.storage.metadata_db)
        self.lineage_repo = LineageMetadataRepository(config.storage.metadata_db)
        self.recovery_repo = RecoveryMetadataRepository(config.storage.metadata_db)
        self.approval_mgr = ApprovalManager(config)
        self.backup_mgr = BackupAndPromotionManager(config)
        self.restore_svc = VersionRestoreService(config)
        self.replay_engine = HistoricalReplayEngine(config)
        self.reconciler = ReconciliationEngine(config)

    def _record_step(
        self,
        *,
        exec_id: str,
        step_index: int,
        step_name: str,
        status: ExecutionStatus,
        started_at: str,
        details: str,
        artifacts: dict[str, Any] | None = None,
    ) -> RecoveryStepResult:
        res = RecoveryStepResult(
            step_result_id=f"rstep-{uuid.uuid4().hex[:10]}",
            execution_id=exec_id,
            step_index=step_index,
            step_name=step_name,
            status=status,
            started_at=started_at,
            completed_at=_utc_now_iso(),
            details=details,
            artifacts=artifacts or {},
        )
        self.recovery_repo.record_step_result(res)
        return res

    def _target_paths_for_plan(self, plan: RecoveryPlan) -> dict[str, Path]:
        paths: dict[str, Path] = {}
        for ds_id in plan.expected_output_datasets:
            try:
                paths[ds_id] = self.restore_svc.target_path_for_dataset(ds_id)
            except ValueError:
                p_cfg = self.config.pipelines_config.pipelines.get(plan.affected_pipeline)
                if p_cfg:
                    layer, short = ds_id.split(".", 1)
                    if layer == "bronze" and p_cfg.bronze_file:
                        paths[ds_id] = self.config.storage.bronze_dir / p_cfg.bronze_file
                    elif layer == "silver" and p_cfg.silver_file:
                        paths[ds_id] = self.config.storage.silver_dir / p_cfg.silver_file
                    elif layer == "gold" and p_cfg.gold_file:
                        paths[ds_id] = self.config.storage.gold_dir / p_cfg.gold_file
                    elif layer == "quarantine" and p_cfg.quarantine_file:
                        paths[ds_id] = self.config.storage.quarantine_dir / p_cfg.quarantine_file
                    _ = short
        return paths

    def execute_plan(
        self,
        plan: RecoveryPlan,
        *,
        operator_label: str | None = None,
    ) -> RecoveryExecutionRecord:
        """Execute an explicitly approved recovery plan safely end-to-end."""
        spec = get_registered_action(plan.recovery_action)

        # 1-3. Check plan approval, plan hash, and expiration before acquiring lock
        approval = self.approval_mgr.validate_for_execution(plan)
        actor = operator_label or approval.operator_label

        # Idempotency key prevents accidental duplicate execution of same approved plan
        idem_key = f"idem-{plan.plan_id}-{plan.plan_hash[:12]}"
        prior_exec = self.recovery_repo.get_execution_by_idempotency(idem_key)
        if prior_exec is not None:
            raise RecoveryExecutionError(
                f"Duplicate execution blocked: plan '{plan.plan_id}' was already executed "
                f"as '{prior_exec['execution_id']}' (status={prior_exec['execution_status']})."
            )

        exec_id = f"rexec-{uuid.uuid4().hex[:10]}"
        started_iso = _utc_now_iso()

        # 6. Acquire global recovery lease lock before mutating state
        self.recovery_repo.acquire_lock(
            lock_name="global_recovery",
            execution_id=exec_id,
            plan_id=plan.plan_id,
            ttl_seconds=300,
        )

        exec_rec = RecoveryExecutionRecord(
            execution_id=exec_id,
            plan_id=plan.plan_id,
            approval_id=approval.approval_id,
            incident_id=plan.incident_id,
            pipeline_name=plan.affected_pipeline,
            action_type=plan.recovery_action,
            idempotency_key=idem_key,
            plan_hash=plan.plan_hash,
            execution_status=ExecutionStatus.RUNNING,
            reconciliation_status=ReconciliationStatus.NOT_RUN,
            started_timestamp=started_iso,
            input_versions_json=dict(plan.input_dataset_versions),
            execution_provenance=plan.execution_provenance,
            business_data_provenance=plan.business_data_provenance,
        )
        self.recovery_repo.create_execution(exec_rec)
        self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.EXECUTING)
        self.recovery_repo.transition_incident_state(
            plan.incident_id,
            IncidentRecoveryState.RECOVERY_RUNNING,
            actor_label=actor,
            plan_id=plan.plan_id,
            execution_id=exec_id,
            reason=f"Started recovery execution {exec_id} ({spec.action.value}).",
        )
        self.recovery_repo.record_audit_event(
            event_type="EXECUTION_STARTED",
            actor_label=actor,
            incident_id=plan.incident_id,
            plan_id=plan.plan_id,
            approval_id=approval.approval_id,
            execution_id=exec_id,
            to_state=ExecutionStatus.RUNNING.value,
        )
        emit_traceguard_event(
            self.config,
            event_type=EventType.RECOVERY_EXECUTION_STARTED,
            event_source="traceguard.recovery.executor",
            pipeline_name=plan.affected_pipeline,
            incident_id=plan.incident_id,
            execution_provenance=plan.execution_provenance,
            business_data_provenance=plan.business_data_provenance,
            correlation_id=exec_id,
            payload={
                "execution_id": exec_id,
                "plan_id": plan.plan_id,
                "action_type": plan.recovery_action.value,
                "operator_label": actor,
            },
        )

        step_results: list[RecoveryStepResult] = []
        backups: list[BackupEntry] = []
        outcome_rec: RecoveryExecutionRecord | None = None

        try:
            # 4-5. TOCTOU revalidation immediately before mutating/running
            s1_start = _utc_now_iso()
            rechecked = revalidate_plan_preconditions(
                self.config, plan, ignore_lock_for_execution=True
            )
            if rechecked.stale_reason:
                step_results.append(
                    self._record_step(
                        exec_id=exec_id,
                        step_index=1,
                        step_name="pre_execution_revalidation",
                        status=ExecutionStatus.BLOCKED,
                        started_at=s1_start,
                        details=f"Plan became STALE: {rechecked.stale_reason}",
                    )
                )
                self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.STALE)
                self.recovery_repo.update_approval_status(
                    approval.approval_id, ApprovalStatus.INVALIDATED
                )
                self.recovery_repo.transition_incident_state(
                    plan.incident_id,
                    IncidentRecoveryState.RECOVERY_FAILED,
                    actor_label=actor,
                    plan_id=plan.plan_id,
                    execution_id=exec_id,
                    reason=f"Aborted stale plan {plan.plan_id}: {rechecked.stale_reason}",
                )
                exec_rec = exec_rec.model_copy(
                    update={
                        "execution_status": ExecutionStatus.BLOCKED,
                        "completed_timestamp": _utc_now_iso(),
                        "step_results": step_results,
                        "error_message": f"STALE: {rechecked.stale_reason}",
                    }
                )
                self.recovery_repo.complete_execution(exec_rec)
                outcome_rec = exec_rec
                return exec_rec

            if rechecked.overall_status == PreconditionStatus.FAILED:
                fail_msgs = "; ".join(
                    c.message for c in rechecked.checks if c.status == PreconditionStatus.FAILED
                )
                status_out = (
                    ExecutionStatus.RECOVERY_NOT_SUPPORTED
                    if rechecked.unsupported_reason == "RECOVERY_NOT_SUPPORTED"
                    else ExecutionStatus.MANUAL_INTERVENTION_REQUIRED
                )
                step_results.append(
                    self._record_step(
                        exec_id=exec_id,
                        step_index=1,
                        step_name="pre_execution_revalidation",
                        status=status_out,
                        started_at=s1_start,
                        details=fail_msgs,
                    )
                )
                self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.FAILED)
                self.recovery_repo.transition_incident_state(
                    plan.incident_id,
                    IncidentRecoveryState.RECOVERY_FAILED,
                    actor_label=actor,
                    plan_id=plan.plan_id,
                    execution_id=exec_id,
                    reason=f"Precondition failure before execution: {fail_msgs}",
                )
                exec_rec = exec_rec.model_copy(
                    update={
                        "execution_status": status_out,
                        "completed_timestamp": _utc_now_iso(),
                        "step_results": step_results,
                        "error_message": fail_msgs,
                    }
                )
                self.recovery_repo.complete_execution(exec_rec)
                outcome_rec = exec_rec
                return exec_rec

            step_results.append(
                self._record_step(
                    exec_id=exec_id,
                    step_index=1,
                    step_name="pre_execution_revalidation",
                    status=ExecutionStatus.COMPLETED,
                    started_at=s1_start,
                    details="Preconditions & fingerprints revalidated cleanly.",
                )
            )

            # Dispatch strictly to allowlisted handlers
            if spec.action in {RecoveryAction.REVALIDATE_DATASET, RecoveryAction.RECONCILE_OUTPUT}:
                outcome_rec = self._execute_read_only_handler(
                    plan=plan,
                    exec_rec=exec_rec,
                    approval_id=approval.approval_id,
                    actor=actor,
                    step_results=step_results,
                )
                return outcome_rec

            # 7. Prepare backups before mutating active storage
            s2_start = _utc_now_iso()
            target_paths = self._target_paths_for_plan(plan)
            backups = self.backup_mgr.create_backups(
                execution_id=exec_id, target_paths=target_paths
            )
            backup_locs = [str(b.backup_path) for b in backups if b.backup_path is not None]
            step_results.append(
                self._record_step(
                    exec_id=exec_id,
                    step_index=2,
                    step_name="prepare_backups",
                    status=ExecutionStatus.COMPLETED,
                    started_at=s2_start,
                    details=f"Backed up {len(backup_locs)} active artifact(s).",
                    artifacts={"backups": backup_locs},
                )
            )

            if spec.action == RecoveryAction.RESTORE_PREVIOUS_VALID_VERSION:
                outcome_rec = self._execute_restore_handler(
                    plan=plan,
                    exec_rec=exec_rec,
                    approval_id=approval.approval_id,
                    actor=actor,
                    backups=backups,
                    backup_locs=backup_locs,
                    step_results=step_results,
                )
                return outcome_rec

            outcome_rec = self._execute_replay_handler(
                plan=plan,
                exec_rec=exec_rec,
                approval_id=approval.approval_id,
                actor=actor,
                backups=backups,
                backup_locs=backup_locs,
                step_results=step_results,
            )
            return outcome_rec

        except Exception as exc:
            err_msg = str(exc)
            if backups:
                self.backup_mgr.rollback_from_backups(backups)
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.FAILED)
            self.recovery_repo.transition_incident_state(
                plan.incident_id,
                IncidentRecoveryState.RECOVERY_FAILED,
                actor_label=actor,
                plan_id=plan.plan_id,
                execution_id=exec_id,
                reason=f"Execution failed ({err_msg}); preserved backups intact.",
            )
            exec_rec = exec_rec.model_copy(
                update={
                    "execution_status": ExecutionStatus.FAILED,
                    "completed_timestamp": _utc_now_iso(),
                    "backup_locations": [str(b.backup_path) for b in backups if b.backup_path],
                    "step_results": step_results,
                    "error_message": err_msg,
                }
            )
            self.recovery_repo.complete_execution(exec_rec)
            self.recovery_repo.record_audit_event(
                event_type="EXECUTION_FAILED",
                actor_label=actor,
                incident_id=plan.incident_id,
                plan_id=plan.plan_id,
                approval_id=approval.approval_id,
                execution_id=exec_id,
                to_state=ExecutionStatus.FAILED.value,
                details={"error": err_msg},
            )
            outcome_rec = exec_rec
            return exec_rec
        finally:
            if outcome_rec is not None:
                is_ok = outcome_rec.execution_status == ExecutionStatus.COMPLETED
                emit_traceguard_event(
                    self.config,
                    event_type=(
                        EventType.RECOVERY_EXECUTION_COMPLETED
                        if is_ok
                        else EventType.RECOVERY_EXECUTION_FAILED
                    ),
                    event_source="traceguard.recovery.executor",
                    pipeline_name=plan.affected_pipeline,
                    incident_id=plan.incident_id,
                    execution_provenance=plan.execution_provenance,
                    business_data_provenance=plan.business_data_provenance,
                    correlation_id=outcome_rec.execution_id,
                    payload={
                        "execution_id": outcome_rec.execution_id,
                        "plan_id": plan.plan_id,
                        "execution_status": outcome_rec.execution_status.value,
                        "reconciliation_status": outcome_rec.reconciliation_status.value,
                        "error_message": outcome_rec.error_message,
                    },
                )
            # 13. Always release execution lock cleanly
            self.recovery_repo.release_lock(lock_name="global_recovery", execution_id=exec_id)

    def _execute_read_only_handler(
        self,
        *,
        plan: RecoveryPlan,
        exec_rec: RecoveryExecutionRecord,
        approval_id: str,
        actor: str,
        step_results: list[RecoveryStepResult],
    ) -> RecoveryExecutionRecord:
        s_start = _utc_now_iso()
        target_ds = plan.affected_datasets[0]
        target_path = self.restore_svc.target_path_for_dataset(target_ds)
        val_results: list[dict[str, Any]] = []

        if plan.recovery_action == RecoveryAction.REVALIDATE_DATASET:
            rev = self.replay_engine.revalidate_existing_dataset(
                dataset_id=target_ds, file_path=target_path
            )
            val_results.append(rev)
            rec_res = self.reconciler.reconcile_dataset(
                dataset_id=target_ds, candidate_path=target_path
            )
            val_results.append(rec_res.model_dump())
            passed = (
                rev["overall_status"] != "FAIL"
                and rec_res.status != ReconciliationStatus.VALIDATION_FAILED
            )
            reconcile_status = (
                ReconciliationStatus.VALIDATION_FAILED if not passed else rec_res.status
            )
        else:
            rec_res = self.reconciler.reconcile_dataset(
                dataset_id=target_ds, candidate_path=target_path
            )
            val_results.append(rec_res.model_dump())
            reconcile_status = rec_res.status
            passed = rec_res.status != ReconciliationStatus.VALIDATION_FAILED

        final_exec_status = (
            ExecutionStatus.COMPLETED if passed else ExecutionStatus.VALIDATION_FAILED
        )
        step_results.append(
            self._record_step(
                exec_id=exec_rec.execution_id,
                step_index=len(step_results) + 1,
                step_name=plan.recovery_action.value.lower(),
                status=final_exec_status,
                started_at=s_start,
                details=f"Read-only verification completed: {reconcile_status.value}.",
                artifacts={"validation_results": val_results},
            )
        )
        self.recovery_repo.update_approval_status(approval_id, ApprovalStatus.CONSUMED)
        self.recovery_repo.update_plan_status(
            plan.plan_id,
            PlanStatus.COMPLETED if passed else PlanStatus.FAILED,
        )
        # Read-only validation never auto-marks a broken incident RECOVERED
        new_inc_state = (
            IncidentRecoveryState.INVESTIGATION_COMPLETE
            if passed
            else IncidentRecoveryState.RECOVERY_VALIDATION_FAILED
        )
        self.recovery_repo.transition_incident_state(
            plan.incident_id,
            new_inc_state,
            actor_label=actor,
            plan_id=plan.plan_id,
            execution_id=exec_rec.execution_id,
            reason=f"Read-only {plan.recovery_action.value} -> {reconcile_status.value}.",
        )
        exec_rec = exec_rec.model_copy(
            update={
                "execution_status": final_exec_status,
                "reconciliation_status": reconcile_status,
                "completed_timestamp": _utc_now_iso(),
                "validation_results": val_results,
                "step_results": step_results,
            }
        )
        self.recovery_repo.complete_execution(exec_rec)
        return exec_rec

    def _execute_restore_handler(
        self,
        *,
        plan: RecoveryPlan,
        exec_rec: RecoveryExecutionRecord,
        approval_id: str,
        actor: str,
        backups: list[BackupEntry],
        backup_locs: list[str],
        step_results: list[RecoveryStepResult],
    ) -> RecoveryExecutionRecord:
        ds_restore = plan.affected_datasets[0]
        ver_id = plan.target_restore_version_id
        if not ver_id:
            raise RecoveryNotSupportedError(
                "MANUAL_INTERVENTION_REQUIRED",
                "No target_restore_version_id specified for restoration.",
            )

        s_stage = _utc_now_iso()
        prep = self.restore_svc.stage_and_validate_restore(
            execution_id=exec_rec.execution_id,
            dataset_id=ds_restore,
            version_id=ver_id,
        )
        step_results.append(
            self._record_step(
                exec_id=exec_rec.execution_id,
                step_index=len(step_results) + 1,
                step_name="stage_and_validate_restore",
                status=ExecutionStatus.COMPLETED,
                started_at=s_stage,
                details=f"Verified & staged artifact {ver_id} ({prep.record_count} rows).",
                artifacts={"staged_file": str(prep.staged_file)},
            )
        )

        # Reconcile staged restore candidate BEFORE atomic promotion
        s_rec = _utc_now_iso()
        rec_res = self.reconciler.reconcile_dataset(
            dataset_id=ds_restore,
            candidate_path=prep.staged_file,
            baseline_version_id=ver_id,
        )
        if rec_res.status == ReconciliationStatus.VALIDATION_FAILED:
            step_results.append(
                self._record_step(
                    exec_id=exec_rec.execution_id,
                    step_index=len(step_results) + 1,
                    step_name="reconcile_staged_restore",
                    status=ExecutionStatus.VALIDATION_FAILED,
                    started_at=s_rec,
                    details=rec_res.summary,
                )
            )
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.FAILED)
            self.recovery_repo.transition_incident_state(
                plan.incident_id,
                IncidentRecoveryState.RECOVERY_VALIDATION_FAILED,
                actor_label=actor,
                plan_id=plan.plan_id,
                execution_id=exec_rec.execution_id,
                reason=f"Staged restore failed reconciliation: {rec_res.summary}",
            )
            exec_rec = exec_rec.model_copy(
                update={
                    "execution_status": ExecutionStatus.VALIDATION_FAILED,
                    "reconciliation_status": ReconciliationStatus.VALIDATION_FAILED,
                    "completed_timestamp": _utc_now_iso(),
                    "backup_locations": backup_locs,
                    "validation_results": [rec_res.model_dump()],
                    "step_results": step_results,
                    "error_message": rec_res.summary,
                }
            )
            self.recovery_repo.complete_execution(exec_rec)
            return exec_rec

        step_results.append(
            self._record_step(
                exec_id=exec_rec.execution_id,
                step_index=len(step_results) + 1,
                step_name="reconcile_staged_restore",
                status=ExecutionStatus.COMPLETED,
                started_at=s_rec,
                details=rec_res.summary,
            )
        )

        # Atomic promotion
        s_prom = _utc_now_iso()
        try:
            promoted_fps = self.backup_mgr.promote_staged_files(
                staged_targets=[(ds_restore, prep.staged_file, prep.target_path)],
                backups=backups,
            )
        except Exception as exc:
            self.backup_mgr.rollback_from_backups(backups)
            step_results.append(
                self._record_step(
                    exec_id=exec_rec.execution_id,
                    step_index=len(step_results) + 1,
                    step_name="atomic_promote_restore",
                    status=ExecutionStatus.ROLLED_BACK,
                    started_at=s_prom,
                    details=f"Promotion failed ({exc}); rolled back from backup.",
                )
            )
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.FAILED)
            self.recovery_repo.transition_incident_state(
                plan.incident_id,
                IncidentRecoveryState.RECOVERY_FAILED,
                actor_label=actor,
                plan_id=plan.plan_id,
                execution_id=exec_rec.execution_id,
                reason=f"Restore promotion failed and rolled back: {exc}",
            )
            exec_rec = exec_rec.model_copy(
                update={
                    "execution_status": ExecutionStatus.ROLLED_BACK,
                    "reconciliation_status": rec_res.status,
                    "completed_timestamp": _utc_now_iso(),
                    "backup_locations": backup_locs,
                    "validation_results": [rec_res.model_dump()],
                    "step_results": step_results,
                    "error_message": str(exc),
                }
            )
            self.recovery_repo.complete_execution(exec_rec)
            return exec_rec

        new_ver_id = self.replay_engine.record_restore_lineage_event(
            dataset_id=ds_restore,
            restored_path=prep.target_path,
            restored_from_version_id=ver_id,
            pipeline_name=plan.affected_pipeline,
        )
        self.backup_mgr.archive_valid_version_snapshot(
            execution_id=exec_rec.execution_id,
            dataset_id=ds_restore,
            version_id=new_ver_id,
            file_path=prep.target_path,
        )
        self._refresh_lineage_after_recovery(plan.incident_id)
        step_results.append(
            self._record_step(
                exec_id=exec_rec.execution_id,
                step_index=len(step_results) + 1,
                step_name="atomic_promote_restore",
                status=ExecutionStatus.COMPLETED,
                started_at=s_prom,
                details=f"Atomically restored {ds_restore} -> new version {new_ver_id}.",
                artifacts={"promoted_fingerprints": promoted_fps, "new_version_id": new_ver_id},
            )
        )

        self.recovery_repo.update_approval_status(approval_id, ApprovalStatus.CONSUMED)
        self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.COMPLETED)
        self.recovery_repo.transition_incident_state(
            plan.incident_id,
            IncidentRecoveryState.RECOVERED,
            actor_label=actor,
            plan_id=plan.plan_id,
            execution_id=exec_rec.execution_id,
            reason=(
                f"Verified restoration of {ds_restore} from {ver_id} (new version {new_ver_id})."
            ),
        )
        exec_rec = exec_rec.model_copy(
            update={
                "execution_status": ExecutionStatus.COMPLETED,
                "reconciliation_status": rec_res.status,
                "completed_timestamp": _utc_now_iso(),
                "output_versions_json": {ds_restore: new_ver_id},
                "backup_locations": backup_locs,
                "validation_results": [rec_res.model_dump()],
                "step_results": step_results,
            }
        )
        self.recovery_repo.complete_execution(exec_rec)
        return exec_rec

    def _execute_replay_handler(
        self,
        *,
        plan: RecoveryPlan,
        exec_rec: RecoveryExecutionRecord,
        approval_id: str,
        actor: str,
        backups: list[BackupEntry],
        backup_locs: list[str],
        step_results: list[RecoveryStepResult],
    ) -> RecoveryExecutionRecord:
        s_run = _utc_now_iso()
        staged_out = self.replay_engine.execute_in_staging(
            execution_id=exec_rec.execution_id,
            execution_order=plan.execution_order,
            use_immutable_raw=(plan.recovery_action == RecoveryAction.REPLAY_FROM_RAW),
            window_start=plan.replay_window_start,
            window_end=plan.replay_window_end,
        )
        if staged_out.failed_run is not None:
            err_msg = (
                f"Staged execution of '{staged_out.failed_run.pipeline_name}' failed: "
                f"{staged_out.failed_run.error_message}"
            )
            step_results.append(
                self._record_step(
                    exec_id=exec_rec.execution_id,
                    step_index=len(step_results) + 1,
                    step_name="execute_in_staging",
                    status=ExecutionStatus.VALIDATION_FAILED,
                    started_at=s_run,
                    details=err_msg,
                )
            )
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.FAILED)
            self.recovery_repo.transition_incident_state(
                plan.incident_id,
                IncidentRecoveryState.RECOVERY_VALIDATION_FAILED,
                actor_label=actor,
                plan_id=plan.plan_id,
                execution_id=exec_rec.execution_id,
                reason=f"{err_msg} (active outputs preserved via staging isolation).",
            )
            exec_rec = exec_rec.model_copy(
                update={
                    "execution_status": ExecutionStatus.VALIDATION_FAILED,
                    "reconciliation_status": ReconciliationStatus.VALIDATION_FAILED,
                    "completed_timestamp": _utc_now_iso(),
                    "backup_locations": backup_locs,
                    "step_results": step_results,
                    "error_message": err_msg,
                }
            )
            self.recovery_repo.complete_execution(exec_rec)
            return exec_rec

        step_results.append(
            self._record_step(
                exec_id=exec_rec.execution_id,
                step_index=len(step_results) + 1,
                step_name="execute_in_staging",
                status=ExecutionStatus.COMPLETED,
                started_at=s_run,
                details=f"Executed {len(staged_out.run_records)} staged pipeline run(s).",
                artifacts={"run_ids": [r.run_id for r in staged_out.run_records]},
            )
        )

        # Reconcile every staged Silver/Gold output BEFORE promotion
        s_rec = _utc_now_iso()
        reconcile_results: list[dict[str, Any]] = []
        any_failed = False
        any_partial = staged_out.is_window_replay
        for ds_id, staged_file, _ in staged_out.staged_targets:
            if not ds_id.startswith(("silver.", "gold.")):
                continue
            r_res = self.reconciler.reconcile_dataset(
                dataset_id=ds_id,
                candidate_path=staged_file,
                is_window_replay=staged_out.is_window_replay and ds_id != "gold.daily_revenue",
                silver_dir_override=staged_out.staged_silver_dir,
            )
            reconcile_results.append(r_res.model_dump())
            if r_res.status == ReconciliationStatus.VALIDATION_FAILED:
                any_failed = True
            elif r_res.status == ReconciliationStatus.PARTIAL:
                any_partial = True

        overall_reconcile = (
            ReconciliationStatus.VALIDATION_FAILED
            if any_failed
            else (ReconciliationStatus.PARTIAL if any_partial else ReconciliationStatus.VALIDATED)
        )
        if any_failed:
            step_results.append(
                self._record_step(
                    exec_id=exec_rec.execution_id,
                    step_index=len(step_results) + 1,
                    step_name="reconcile_staged_outputs",
                    status=ExecutionStatus.VALIDATION_FAILED,
                    started_at=s_rec,
                    details="One or more staged datasets failed reconciliation; promotion blocked.",
                )
            )
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.FAILED)
            self.recovery_repo.transition_incident_state(
                plan.incident_id,
                IncidentRecoveryState.RECOVERY_VALIDATION_FAILED,
                actor_label=actor,
                plan_id=plan.plan_id,
                execution_id=exec_rec.execution_id,
                reason="Reconciliation failed on staged outputs; active datasets untouched.",
            )
            exec_rec = exec_rec.model_copy(
                update={
                    "execution_status": ExecutionStatus.VALIDATION_FAILED,
                    "reconciliation_status": ReconciliationStatus.VALIDATION_FAILED,
                    "completed_timestamp": _utc_now_iso(),
                    "backup_locations": backup_locs,
                    "validation_results": reconcile_results,
                    "step_results": step_results,
                    "error_message": "Staged output reconciliation failed.",
                }
            )
            self.recovery_repo.complete_execution(exec_rec)
            return exec_rec

        step_results.append(
            self._record_step(
                exec_id=exec_rec.execution_id,
                step_index=len(step_results) + 1,
                step_name="reconcile_staged_outputs",
                status=ExecutionStatus.COMPLETED,
                started_at=s_rec,
                details=(
                    f"Reconciled {len(reconcile_results)} dataset(s): {overall_reconcile.value}."
                ),
            )
        )

        # Atomically promote staged targets (+ quarantine files if produced)
        s_prom = _utc_now_iso()
        all_promotions = [*staged_out.staged_targets, *staged_out.quarantine_targets]
        try:
            promoted_fps = self.backup_mgr.promote_staged_files(
                staged_targets=all_promotions,
                backups=backups,
            )
        except Exception as exc:
            self.backup_mgr.rollback_from_backups(backups)
            step_results.append(
                self._record_step(
                    exec_id=exec_rec.execution_id,
                    step_index=len(step_results) + 1,
                    step_name="atomic_promote_outputs",
                    status=ExecutionStatus.ROLLED_BACK,
                    started_at=s_prom,
                    details=f"Promotion failed ({exc}); rolled back active files from backup.",
                )
            )
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.FAILED)
            self.recovery_repo.transition_incident_state(
                plan.incident_id,
                IncidentRecoveryState.RECOVERY_FAILED,
                actor_label=actor,
                plan_id=plan.plan_id,
                execution_id=exec_rec.execution_id,
                reason=f"Promotion failure rolled back: {exc}",
            )
            exec_rec = exec_rec.model_copy(
                update={
                    "execution_status": ExecutionStatus.ROLLED_BACK,
                    "reconciliation_status": overall_reconcile,
                    "completed_timestamp": _utc_now_iso(),
                    "backup_locations": backup_locs,
                    "validation_results": reconcile_results,
                    "step_results": step_results,
                    "error_message": str(exc),
                }
            )
            self.recovery_repo.complete_execution(exec_rec)
            return exec_rec

        # Archive newly promoted valid snapshots for future restore operations
        for ds_id, _, active_path in staged_out.staged_targets:
            ver_id = staged_out.version_ids_by_dataset.get(ds_id)
            if (
                ver_id
                and active_path.is_file()
                and ds_id.startswith(("silver.", "gold.", "bronze."))
            ):
                self.backup_mgr.archive_valid_version_snapshot(
                    execution_id=exec_rec.execution_id,
                    dataset_id=ds_id,
                    version_id=ver_id,
                    file_path=active_path,
                )

        self._refresh_lineage_after_recovery(plan.incident_id)
        step_results.append(
            self._record_step(
                exec_id=exec_rec.execution_id,
                step_index=len(step_results) + 1,
                step_name="atomic_promote_outputs",
                status=ExecutionStatus.COMPLETED,
                started_at=s_prom,
                details=f"Atomically promoted {len(all_promotions)} validated artifact(s).",
                artifacts={"promoted_fingerprints": promoted_fps},
            )
        )

        self.recovery_repo.update_approval_status(approval_id, ApprovalStatus.CONSUMED)
        self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.COMPLETED)
        self.recovery_repo.transition_incident_state(
            plan.incident_id,
            IncidentRecoveryState.RECOVERED,
            actor_label=actor,
            plan_id=plan.plan_id,
            execution_id=exec_rec.execution_id,
            reason=f"Validated promotion & reconciliation completed ({overall_reconcile.value}).",
        )
        exec_rec = exec_rec.model_copy(
            update={
                "execution_status": ExecutionStatus.COMPLETED,
                "reconciliation_status": overall_reconcile,
                "completed_timestamp": _utc_now_iso(),
                "output_versions_json": staged_out.version_ids_by_dataset,
                "backup_locations": backup_locs,
                "validation_results": reconcile_results,
                "step_results": step_results,
            }
        )
        self.recovery_repo.complete_execution(exec_rec)
        self.recovery_repo.record_audit_event(
            event_type="EXECUTION_COMPLETED",
            actor_label=actor,
            incident_id=plan.incident_id,
            plan_id=plan.plan_id,
            approval_id=approval_id,
            execution_id=exec_id_or(exec_rec),
            to_state=ExecutionStatus.COMPLETED.value,
            details={"reconciliation_status": overall_reconcile.value},
        )
        return exec_rec

    def _refresh_lineage_after_recovery(self, incident_id: str) -> None:
        lineage_svc = LineageService(self.config)
        lineage_svc.prepare_static_lineage()
        for inc in self.meta_repo.list_incidents(limit=100):
            if inc["incident_id"] == incident_id:
                lineage_svc.impact_analyzer.associate_incident_with_impact(inc)


def exec_id_or(rec: RecoveryExecutionRecord) -> str:
    return rec.execution_id


__all__ = [
    "ApprovalError",
    "RecoveryExecutionError",
    "RecoveryExecutor",
    "RecoveryLockConflictError",
]
