"""High-level orchestration facade coordinating planning, dry-run, approval, & execution."""

from __future__ import annotations

from traceguard.config.loader import TraceGuardConfig
from traceguard.recovery.approval import ApprovalManager
from traceguard.recovery.audit import RecoveryMetadataRepository
from traceguard.recovery.dry_run import DryRunEngine
from traceguard.recovery.executor import RecoveryExecutor
from traceguard.recovery.models import (
    AIAdvisoryRecommendation,
    ApprovalRecord,
    DryRunPreview,
    IncidentRecoveryState,
    RecoveryAction,
    RecoveryExecutionRecord,
    RecoveryPlan,
)
from traceguard.recovery.planner import RecoveryPlanner, extract_ai_recovery_advisory
from traceguard.recovery.preconditions import revalidate_plan_preconditions
from traceguard.recovery.registry import list_registered_actions
from traceguard.recovery.restore import VersionRestoreService


class RecoveryService:
    """Single clean entrypoint used by CLI commands, Streamlit Section I, & Chaos Lab tests."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.repo = RecoveryMetadataRepository(config.storage.metadata_db)
        self.planner = RecoveryPlanner(config)
        self.dry_runner = DryRunEngine(config)
        self.approver = ApprovalManager(config)
        self.executor = RecoveryExecutor(config)
        self.restore_svc = VersionRestoreService(config)

    def supported_actions(self):
        return list_registered_actions()

    def get_ai_advisory(self, incident_id: str) -> AIAdvisoryRecommendation | None:
        """Read-only advisory lookup from prior Phase 4 AI investigations (never executes)."""
        return extract_ai_recovery_advisory(self.config, incident_id)

    def create_plan(
        self,
        *,
        incident_id: str,
        action: RecoveryAction | str,
        affected_pipeline: str | None = None,
        target_dataset_id: str | None = None,
        target_restore_version_id: str | None = None,
        replay_window_start: str | None = None,
        replay_window_end: str | None = None,
        ttl_minutes: int = 60,
        operator_label: str = "operator",
    ) -> RecoveryPlan:
        return self.planner.create_plan(
            incident_id=incident_id,
            action=action,
            affected_pipeline=affected_pipeline,
            target_dataset_id=target_dataset_id,
            target_restore_version_id=target_restore_version_id,
            replay_window_start=replay_window_start,
            replay_window_end=replay_window_end,
            ttl_minutes=ttl_minutes,
            operator_label=operator_label,
        )

    def run_dry_run(self, plan_id: str, *, operator_label: str = "operator") -> DryRunPreview:
        plan = self.repo.get_plan(plan_id)
        if plan is None:
            raise ValueError(f"Recovery plan not found: {plan_id}")
        return self.dry_runner.run_dry_run(plan, actor_label=operator_label)

    def validate_plan(self, plan_id: str):
        plan = self.repo.get_plan(plan_id)
        if plan is None:
            raise ValueError(f"Recovery plan not found: {plan_id}")
        return revalidate_plan_preconditions(self.config, plan)

    def approve_plan(
        self,
        plan_id: str,
        *,
        operator_label: str,
        approval_phrase: str,
    ) -> ApprovalRecord:
        plan = self.repo.get_plan(plan_id)
        if plan is None:
            raise ValueError(f"Recovery plan not found: {plan_id}")
        return self.approver.approve_plan(
            plan,
            operator_label=operator_label,
            approval_phrase=approval_phrase,
        )

    def execute_plan(
        self,
        plan_id: str,
        *,
        operator_label: str | None = None,
    ) -> RecoveryExecutionRecord:
        plan = self.repo.get_plan(plan_id)
        if plan is None:
            raise ValueError(f"Recovery plan not found: {plan_id}")
        return self.executor.execute_plan(plan, operator_label=operator_label)

    def close_recovered_incident(
        self,
        incident_id: str,
        *,
        operator_label: str,
        reason: str = "Human operator verified recovery and closed incident.",
    ) -> None:
        self.repo.transition_incident_state(
            incident_id,
            IncidentRecoveryState.CLOSED,
            actor_label=operator_label,
            reason=reason,
        )

    def list_dataset_versions(self, dataset_id: str) -> list[dict]:
        return self.restore_svc.summarize_available_versions(dataset_id)

    def create_restore_plan(
        self,
        *,
        incident_id: str,
        dataset_id: str,
        version_id: str,
        operator_label: str = "operator",
    ) -> RecoveryPlan:
        return self.create_plan(
            incident_id=incident_id,
            action=RecoveryAction.RESTORE_PREVIOUS_VALID_VERSION,
            target_dataset_id=dataset_id,
            target_restore_version_id=version_id,
            operator_label=operator_label,
        )
