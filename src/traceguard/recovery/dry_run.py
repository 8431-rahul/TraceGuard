"""Read-only recovery dry-run engine (DRY_RUN_ONLY) with zero business data mutation."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.graph import LineageGraph
from traceguard.lineage.registry import normalize_canonical_path
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.recovery.audit import RecoveryMetadataRepository
from traceguard.recovery.models import (
    DryRunPreview,
    IncidentRecoveryState,
    PlanStatus,
    PreconditionStatus,
    RecoveryPlan,
)
from traceguard.recovery.preconditions import revalidate_plan_preconditions
from traceguard.recovery.registry import get_registered_action


class DryRunEngine:
    """Previews planned recovery actions without touching raw, Bronze, Silver, or Gold files."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.lineage_repo = LineageMetadataRepository(config.storage.metadata_db)
        self.recovery_repo = RecoveryMetadataRepository(config.storage.metadata_db)

    def run_dry_run(self, plan: RecoveryPlan, *, actor_label: str = "operator") -> DryRunPreview:
        """Compute & persist a non-mutating DRY_RUN_ONLY preview for ``plan``."""
        spec = get_registered_action(plan.recovery_action)
        fresh_pre = revalidate_plan_preconditions(self.config, plan)

        graph = LineageGraph.from_repository(self.lineage_repo)
        downstream = sorted(
            {str(node["label"]) for node in graph.downstream(f"pipeline:{plan.affected_pipeline}")}
        )

        # Resolve current dataset versions
        current_versions: dict[str, str | None] = dict(plan.input_dataset_versions)
        for ds_id in plan.affected_datasets:
            latest = self.lineage_repo.get_latest_valid_version(ds_id)
            current_versions[ds_id] = str(latest["dataset_version_id"]) if latest else None

        modified_files: list[str] = []
        if spec.modifies_business_outputs:
            for ds_id in plan.expected_output_datasets:
                ds_rec = self.lineage_repo.get_dataset(ds_id)
                if ds_rec and ds_rec.get("canonical_path"):
                    modified_files.append(str(ds_rec["canonical_path"]))
                else:
                    modified_files.append(
                        normalize_canonical_path(
                            self.config.project_root / "data" / ds_id.replace(".", "/"),
                            self.config.project_root,
                        )
                    )

        passed = [c for c in fresh_pre.checks if c.status == PreconditionStatus.PASSED]
        failed = [c for c in fresh_pre.checks if c.status == PreconditionStatus.FAILED]
        manual = [c for c in fresh_pre.checks if c.status == PreconditionStatus.NEEDS_MANUAL_REVIEW]

        if fresh_pre.stale_reason:
            expected_outcome = f"BLOCKED_STALE: {fresh_pre.stale_reason}"
        elif failed:
            expected_outcome = (
                "BLOCKED_PRECONDITIONS: Requires manual intervention before recovery can run."
            )
        elif spec.modifies_business_outputs:
            expected_outcome = (
                f"Will execute {spec.action.value} across {plan.execution_order} in staging, "
                f"back up {plan.output_backup_requirements}, run quality + reconciliation, and "
                "atomically promote validated outputs."
            )
        else:
            expected_outcome = (
                f"Read-only {spec.action.value} check over {plan.affected_datasets} without "
                "modifying any datasets."
            )

        preview = DryRunPreview(
            dry_run_id=f"dry-{uuid.uuid4().hex[:10]}",
            mode="DRY_RUN_ONLY",
            plan_id=plan.plan_id,
            plan_hash=plan.plan_hash,
            recovery_action=plan.recovery_action,
            input_datasets=list(plan.input_dataset_versions.keys()),
            current_versions=current_versions,
            expected_output_datasets=list(plan.expected_output_datasets),
            downstream_dependencies=downstream,
            execution_order=list(plan.execution_order),
            backup_requirements=list(plan.output_backup_requirements),
            validation_steps=list(plan.validation_steps),
            potentially_modified_files=modified_files,
            expected_outcome=expected_outcome,
            passed_preconditions=passed,
            failed_preconditions=failed,
            manual_review_preconditions=manual,
            risk_level=plan.risk_level,
            fingerprint_snapshot=fresh_pre.source_fingerprints,
            executed_at=datetime.now(UTC).isoformat(),
        )
        self.recovery_repo.record_dry_run(preview)

        # Advance plan lifecycle cleanly unless already approved/completed/failed/blocked
        if fresh_pre.stale_reason:
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.STALE)
        elif (
            plan.plan_status in {PlanStatus.DRAFT, PlanStatus.DRY_RUN_READY}
            and fresh_pre.overall_status == PreconditionStatus.PASSED
        ):
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.AWAITING_APPROVAL)
            self.recovery_repo.transition_incident_state(
                plan.incident_id,
                IncidentRecoveryState.AWAITING_APPROVAL,
                actor_label=actor_label,
                plan_id=plan.plan_id,
                reason=f"Dry-run {preview.dry_run_id} passed; awaiting human approval.",
            )

        self.recovery_repo.record_audit_event(
            event_type="DRY_RUN_EXECUTED",
            actor_label=actor_label,
            incident_id=plan.incident_id,
            plan_id=plan.plan_id,
            details={
                "dry_run_id": preview.dry_run_id,
                "mode": "DRY_RUN_ONLY",
                "passed": len(passed),
                "failed": len(failed),
                "stale_reason": fresh_pre.stale_reason,
            },
        )
        return preview
