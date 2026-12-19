"""Parameterized SQLite repository for Phase 5 recovery plans, approvals, executions, & locks."""

from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from traceguard.metadata.database import initialize_database, sqlite_connection
from traceguard.recovery.models import (
    ApprovalRecord,
    ApprovalStatus,
    DryRunPreview,
    IncidentRecoveryState,
    PlanStatus,
    RecoveryExecutionRecord,
    RecoveryPlan,
    RecoveryStepResult,
)


def utc_now() -> datetime:
    return datetime.now(UTC)


def utc_now_iso() -> str:
    return utc_now().isoformat()


_BASE_INCIDENT_STATUS_MAP: dict[IncidentRecoveryState, str] = {
    IncidentRecoveryState.OPEN: "OPEN",
    IncidentRecoveryState.INVESTIGATION_COMPLETE: "OPEN",
    IncidentRecoveryState.RECOVERY_PLANNED: "ACKNOWLEDGED",
    IncidentRecoveryState.AWAITING_APPROVAL: "ACKNOWLEDGED",
    IncidentRecoveryState.RECOVERY_RUNNING: "ACKNOWLEDGED",
    IncidentRecoveryState.RECOVERY_FAILED: "OPEN",
    IncidentRecoveryState.RECOVERY_VALIDATION_FAILED: "OPEN",
    IncidentRecoveryState.RECOVERED: "RESOLVED",
    IncidentRecoveryState.CLOSED: "RESOLVED",
}


class RecoveryLockConflictError(RuntimeError):
    """Raised when an active non-expired recovery execution lock prevents concurrency."""


class RecoveryMetadataRepository:
    """SQLite persistence and lease-based lock manager for Phase 5 recovery operations."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        initialize_database(self.db_path)

    # ------------------------------------------------------------------
    # PLANS & STEPS
    # ------------------------------------------------------------------
    def save_plan(self, plan: RecoveryPlan) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO recovery_plans (
                    plan_id, incident_id, recovery_action, affected_pipeline,
                    affected_datasets_json, execution_order_json, input_dataset_versions_json,
                    expected_output_datasets_json, output_backup_requirements_json,
                    preconditions_json, validation_steps_json,
                    execution_provenance, business_data_provenance,
                    generated_timestamp, expiration_timestamp, plan_hash, plan_status,
                    risk_level, unsupported_operations_json, estimated_impact,
                    replay_window_start, replay_window_end, target_restore_version_id,
                    config_hash, source_fingerprints_json, schema_fingerprints_json,
                    ai_advisory_summary, plan_json
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                """,
                (
                    plan.plan_id,
                    plan.incident_id,
                    plan.recovery_action.value,
                    plan.affected_pipeline,
                    json.dumps(plan.affected_datasets),
                    json.dumps(plan.execution_order),
                    json.dumps(plan.input_dataset_versions),
                    json.dumps(plan.expected_output_datasets),
                    json.dumps(plan.output_backup_requirements),
                    plan.preconditions.model_dump_json(),
                    json.dumps(plan.validation_steps),
                    plan.execution_provenance,
                    plan.business_data_provenance,
                    plan.generated_timestamp,
                    plan.expiration_timestamp,
                    plan.plan_hash,
                    plan.plan_status.value,
                    plan.risk_level,
                    json.dumps(plan.unsupported_operations),
                    plan.estimated_impact,
                    plan.replay_window_start,
                    plan.replay_window_end,
                    plan.target_restore_version_id,
                    plan.config_hash,
                    json.dumps(plan.source_fingerprints),
                    json.dumps(plan.schema_fingerprints),
                    plan.ai_advisory_summary,
                    plan.model_dump_json(),
                ),
            )
            for step in plan.steps:
                conn.execute(
                    """
                    INSERT INTO recovery_plan_steps (
                        step_id, plan_id, step_index, step_name, action_type,
                        target_pipeline, target_dataset, description, parameters_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"pstep-{plan.plan_id}-{step.step_index:02d}",
                        plan.plan_id,
                        step.step_index,
                        step.step_name,
                        step.action_type,
                        step.target_pipeline,
                        step.target_dataset,
                        step.description,
                        json.dumps(step.parameters),
                    ),
                )

    def update_plan_status(self, plan_id: str, new_status: PlanStatus) -> None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT plan_json FROM recovery_plans WHERE plan_id = ?",
                (plan_id,),
            ).fetchone()
            if row is not None and row["plan_json"]:
                payload = json.loads(row["plan_json"])
                payload["plan_status"] = new_status.value
                updated_json = json.dumps(payload)
            else:
                updated_json = "{}"
            conn.execute(
                "UPDATE recovery_plans SET plan_status = ?, plan_json = ? WHERE plan_id = ?",
                (new_status.value, updated_json, plan_id),
            )

    def get_plan(self, plan_id: str) -> RecoveryPlan | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT plan_json, plan_status FROM recovery_plans WHERE plan_id = ?",
                (plan_id,),
            ).fetchone()
        if row is None:
            return None
        plan = RecoveryPlan.model_validate_json(row["plan_json"])
        if plan.plan_status.value != row["plan_status"]:
            plan = plan.model_copy(update={"plan_status": PlanStatus(row["plan_status"])})
        return plan

    def list_plans(
        self,
        *,
        incident_id: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM recovery_plans"
        params: list[Any] = []
        if incident_id:
            sql += " WHERE incident_id = ?"
            params.append(incident_id)
        sql += " ORDER BY generated_timestamp DESC LIMIT ?"
        params.append(limit)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        results: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["affected_datasets"] = json.loads(item["affected_datasets_json"] or "[]")
            item["execution_order"] = json.loads(item["execution_order_json"] or "[]")
            item["unsupported_operations"] = json.loads(item["unsupported_operations_json"] or "[]")
            results.append(item)
        return results

    # ------------------------------------------------------------------
    # DRY RUNS
    # ------------------------------------------------------------------
    def record_dry_run(self, preview: DryRunPreview) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO recovery_dry_runs (
                    dry_run_id, plan_id, plan_hash, mode,
                    overall_precondition_status, preview_json, executed_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    preview.dry_run_id,
                    preview.plan_id,
                    preview.plan_hash,
                    preview.mode,
                    (
                        "FAILED"
                        if preview.failed_preconditions
                        else (
                            "NEEDS_MANUAL_REVIEW"
                            if preview.manual_review_preconditions
                            else "PASSED"
                        )
                    ),
                    preview.model_dump_json(),
                    preview.executed_at,
                ),
            )

    def get_latest_dry_run(self, plan_id: str) -> DryRunPreview | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                """
                SELECT preview_json FROM recovery_dry_runs
                WHERE plan_id = ? ORDER BY executed_at DESC LIMIT 1
                """,
                (plan_id,),
            ).fetchone()
        return DryRunPreview.model_validate_json(row["preview_json"]) if row else None

    # ------------------------------------------------------------------
    # APPROVALS
    # ------------------------------------------------------------------
    def record_approval(self, approval: ApprovalRecord) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO recovery_approvals (
                    approval_id, plan_id, operator_label, approval_phrase,
                    approval_timestamp, expiration_timestamp, plan_hash,
                    approval_status, identity_authenticated, notes
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    approval.approval_id,
                    approval.plan_id,
                    approval.operator_label,
                    approval.approval_phrase,
                    approval.approval_timestamp,
                    approval.expiration_timestamp,
                    approval.plan_hash,
                    approval.approval_status.value,
                    1 if approval.identity_authenticated else 0,
                    approval.notes,
                ),
            )

    def update_approval_status(self, approval_id: str, status: ApprovalStatus) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                "UPDATE recovery_approvals SET approval_status = ? WHERE approval_id = ?",
                (status.value, approval_id),
            )

    def get_latest_approval(self, plan_id: str) -> ApprovalRecord | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                """
                SELECT * FROM recovery_approvals
                WHERE plan_id = ? ORDER BY approval_timestamp DESC LIMIT 1
                """,
                (plan_id,),
            ).fetchone()
        if row is None:
            return None
        d = dict(row)
        d["identity_authenticated"] = bool(d["identity_authenticated"])
        return ApprovalRecord.model_validate(d)

    def list_approvals(
        self, *, plan_id: str | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM recovery_approvals"
        params: list[Any] = []
        if plan_id:
            sql += " WHERE plan_id = ?"
            params.append(plan_id)
        sql += " ORDER BY approval_timestamp DESC LIMIT ?"
        params.append(limit)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # EXECUTIONS & STEP RESULTS
    # ------------------------------------------------------------------
    def create_execution(self, rec: RecoveryExecutionRecord) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO recovery_executions (
                    execution_id, plan_id, approval_id, incident_id, pipeline_name,
                    action_type, idempotency_key, plan_hash, execution_status,
                    reconciliation_status, started_timestamp, completed_timestamp,
                    input_versions_json, output_versions_json, backup_locations_json,
                    validation_results_json, error_message, execution_provenance,
                    business_data_provenance
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    rec.execution_id,
                    rec.plan_id,
                    rec.approval_id,
                    rec.incident_id,
                    rec.pipeline_name,
                    rec.action_type.value,
                    rec.idempotency_key,
                    rec.plan_hash,
                    rec.execution_status.value,
                    rec.reconciliation_status.value,
                    rec.started_timestamp,
                    rec.completed_timestamp,
                    json.dumps(rec.input_versions_json),
                    json.dumps(rec.output_versions_json),
                    json.dumps(rec.backup_locations),
                    json.dumps(rec.validation_results),
                    rec.error_message,
                    rec.execution_provenance,
                    rec.business_data_provenance,
                ),
            )

    def complete_execution(self, rec: RecoveryExecutionRecord) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                UPDATE recovery_executions
                SET execution_status = ?, reconciliation_status = ?,
                    completed_timestamp = ?, output_versions_json = ?,
                    backup_locations_json = ?, validation_results_json = ?,
                    error_message = ?
                WHERE execution_id = ?
                """,
                (
                    rec.execution_status.value,
                    rec.reconciliation_status.value,
                    rec.completed_timestamp,
                    json.dumps(rec.output_versions_json),
                    json.dumps(rec.backup_locations),
                    json.dumps(rec.validation_results),
                    rec.error_message,
                    rec.execution_id,
                ),
            )

    def record_step_result(self, step: RecoveryStepResult) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO recovery_step_results (
                    step_result_id, execution_id, step_index, step_name,
                    status, started_at, completed_at, details, artifacts_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    step.step_result_id,
                    step.execution_id,
                    step.step_index,
                    step.step_name,
                    step.status.value,
                    step.started_at,
                    step.completed_at,
                    step.details,
                    json.dumps(step.artifacts),
                ),
            )

    def get_execution_by_idempotency(self, idempotency_key: str) -> dict[str, Any] | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT * FROM recovery_executions WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
        return self._hydrate_execution_row(row) if row else None

    def get_execution(self, execution_id: str) -> dict[str, Any] | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT * FROM recovery_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            if row is None:
                return None
            step_rows = conn.execute(
                """
                SELECT * FROM recovery_step_results
                WHERE execution_id = ? ORDER BY step_index ASC
                """,
                (execution_id,),
            ).fetchall()
        item = self._hydrate_execution_row(row)
        item["steps"] = [
            {**dict(sr), "artifacts": json.loads(sr["artifacts_json"] or "{}")} for sr in step_rows
        ]
        return item

    def _hydrate_execution_row(self, row: Any) -> dict[str, Any]:
        item = dict(row)
        item["input_versions"] = json.loads(item["input_versions_json"] or "{}")
        item["output_versions"] = json.loads(item["output_versions_json"] or "{}")
        item["backup_locations"] = json.loads(item["backup_locations_json"] or "[]")
        item["validation_results"] = json.loads(item["validation_results_json"] or "[]")
        return item

    def list_executions(
        self,
        *,
        incident_id: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM recovery_executions"
        params: list[Any] = []
        if incident_id:
            sql += " WHERE incident_id = ?"
            params.append(incident_id)
        sql += " ORDER BY started_timestamp DESC LIMIT ?"
        params.append(limit)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        return [self._hydrate_execution_row(r) for r in rows]

    # ------------------------------------------------------------------
    # ARTIFACTS & LOCKS (LEASE-BASED CONCURRENCY)
    # ------------------------------------------------------------------
    def record_artifact(
        self,
        *,
        execution_id: str | None,
        dataset_id: str,
        dataset_version_id: str | None,
        artifact_role: str,
        file_path: str,
        content_fingerprint: str | None,
        schema_fingerprint: str | None,
        record_count: int | None,
        verified: bool = True,
    ) -> str:
        art_id = f"art-{uuid.uuid4().hex[:10]}"
        now = utc_now_iso()
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO recovery_artifacts (
                    artifact_id, execution_id, dataset_id, dataset_version_id,
                    artifact_role, file_path, content_fingerprint, schema_fingerprint,
                    record_count, verified, created_timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    art_id,
                    execution_id,
                    dataset_id,
                    dataset_version_id,
                    artifact_role,
                    file_path,
                    content_fingerprint,
                    schema_fingerprint,
                    record_count,
                    1 if verified else 0,
                    now,
                ),
            )
        return art_id

    def list_artifacts(
        self,
        *,
        dataset_id: str | None = None,
        dataset_version_id: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM recovery_artifacts WHERE 1=1"
        params: list[Any] = []
        if dataset_id:
            sql += " AND dataset_id = ?"
            params.append(dataset_id)
        if dataset_version_id:
            sql += " AND dataset_version_id = ?"
            params.append(dataset_version_id)
        sql += " ORDER BY created_timestamp DESC LIMIT ?"
        params.append(limit)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        return [dict(r) for r in rows]

    def acquire_lock(
        self,
        *,
        lock_name: str = "global_recovery",
        execution_id: str,
        plan_id: str,
        ttl_seconds: int = 300,
    ) -> None:
        """Acquire a lease-bounded recovery lock, reaping only genuinely expired leases."""
        now = utc_now()
        now_iso = now.isoformat()
        exp_iso = (now + timedelta(seconds=ttl_seconds)).isoformat()
        with sqlite_connection(self.db_path) as conn:
            conn.execute("DELETE FROM recovery_locks WHERE expires_at <= ?", (now_iso,))
            try:
                conn.execute(
                    """
                    INSERT INTO recovery_locks (
                        lock_name, execution_id, plan_id, acquired_at, expires_at
                    )
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (lock_name, execution_id, plan_id, now_iso, exp_iso),
                )
            except sqlite3.IntegrityError as exc:
                existing = conn.execute(
                    "SELECT execution_id, plan_id, expires_at "
                    "FROM recovery_locks WHERE lock_name = ?",
                    (lock_name,),
                ).fetchone()
                msg = (
                    f"Recovery lock '{lock_name}' already held by execution="
                    f"{existing['execution_id']} (plan={existing['plan_id']}, "
                    f"expires={existing['expires_at']})."
                    if existing
                    else f"Recovery lock '{lock_name}' is currently held."
                )
                raise RecoveryLockConflictError(msg) from exc

    def release_lock(
        self,
        *,
        lock_name: str = "global_recovery",
        execution_id: str | None = None,
    ) -> None:
        with sqlite_connection(self.db_path) as conn:
            if execution_id:
                conn.execute(
                    "DELETE FROM recovery_locks WHERE lock_name = ? AND execution_id = ?",
                    (lock_name, execution_id),
                )
            else:
                conn.execute("DELETE FROM recovery_locks WHERE lock_name = ?", (lock_name,))

    def get_active_lock(self, lock_name: str = "global_recovery") -> dict[str, Any] | None:
        now_iso = utc_now_iso()
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT * FROM recovery_locks WHERE lock_name = ? AND expires_at > ?",
                (lock_name, now_iso),
            ).fetchone()
        return dict(row) if row else None

    # ------------------------------------------------------------------
    # AUDIT EVENTS & INCIDENT RECOVERY STATE TRANSITIONS
    # ------------------------------------------------------------------
    def record_audit_event(
        self,
        *,
        event_type: str,
        actor_label: str = "system",
        incident_id: str | None = None,
        plan_id: str | None = None,
        approval_id: str | None = None,
        execution_id: str | None = None,
        from_state: str | None = None,
        to_state: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> str:
        ev_id = f"revent-{uuid.uuid4().hex[:10]}"
        now_iso = utc_now_iso()
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO recovery_audit_events (
                    event_id, incident_id, plan_id, approval_id, execution_id,
                    event_type, actor_label, from_state, to_state, details_json, created_timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ev_id,
                    incident_id,
                    plan_id,
                    approval_id,
                    execution_id,
                    event_type,
                    actor_label,
                    from_state,
                    to_state,
                    json.dumps(details or {}),
                    now_iso,
                ),
            )
        return ev_id

    def list_audit_events(
        self,
        *,
        incident_id: str | None = None,
        plan_id: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM recovery_audit_events WHERE 1=1"
        params: list[Any] = []
        if incident_id:
            sql += " AND incident_id = ?"
            params.append(incident_id)
        if plan_id:
            sql += " AND plan_id = ?"
            params.append(plan_id)
        sql += " ORDER BY created_timestamp DESC LIMIT ?"
        params.append(limit)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["details"] = json.loads(item.get("details_json") or "{}")
            out.append(item)
        return out

    def transition_incident_state(
        self,
        incident_id: str,
        new_state: IncidentRecoveryState,
        *,
        actor_label: str = "recovery_engine",
        plan_id: str | None = None,
        execution_id: str | None = None,
        reason: str = "",
    ) -> None:
        """Transition incidents.recovery_state & incident_status safely (keeps description)."""
        base_status = _BASE_INCIDENT_STATUS_MAP[new_state]
        now_iso = utc_now_iso()
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT recovery_state, incident_status FROM incidents WHERE incident_id = ?",
                (incident_id,),
            ).fetchone()
            prev_state = str(row["recovery_state"]) if row else "UNKNOWN"
            conn.execute(
                """
                UPDATE incidents
                SET recovery_state = ?, incident_status = ?
                WHERE incident_id = ?
                """,
                (new_state.value, base_status, incident_id),
            )
            conn.execute(
                """
                INSERT INTO recovery_audit_events (
                    event_id, incident_id, plan_id, approval_id, execution_id,
                    event_type, actor_label, from_state, to_state, details_json, created_timestamp
                )
                VALUES (?, ?, ?, NULL, ?, 'INCIDENT_STATE_TRANSITION', ?, ?, ?, ?, ?)
                """,
                (
                    f"revent-{uuid.uuid4().hex[:10]}",
                    incident_id,
                    plan_id,
                    execution_id,
                    actor_label,
                    prev_state,
                    new_state.value,
                    json.dumps({"base_incident_status": base_status, "reason": reason}),
                    now_iso,
                ),
            )

    def get_recovery_overview(self) -> dict[str, int]:
        with sqlite_connection(self.db_path) as conn:
            plans_cnt = int(conn.execute("SELECT COUNT(*) FROM recovery_plans").fetchone()[0])
            awaiting_cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM recovery_plans "
                    "WHERE plan_status IN ('DRAFT', 'DRY_RUN_READY', 'AWAITING_APPROVAL')"
                ).fetchone()[0]
            )
            running_cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM recovery_executions WHERE execution_status = 'RUNNING'"
                ).fetchone()[0]
            )
            ok_cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM recovery_executions WHERE execution_status = 'COMPLETED'"
                ).fetchone()[0]
            )
            fail_cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM recovery_executions "
                    "WHERE execution_status IN "
                    "('FAILED', 'VALIDATION_FAILED', 'ROLLED_BACK', 'MANUAL_INTERVENTION_REQUIRED')"
                ).fetchone()[0]
            )
        return {
            "total_plans": plans_cnt,
            "awaiting_approval": awaiting_cnt,
            "running_recoveries": running_cnt,
            "successful_recoveries": ok_cnt,
            "failed_recoveries": fail_cnt,
        }
