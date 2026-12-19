"""Explicit single-use human approval enforcement bound to immutable plan hashes."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from traceguard.config.loader import TraceGuardConfig
from traceguard.recovery.audit import RecoveryMetadataRepository
from traceguard.recovery.models import (
    ApprovalRecord,
    ApprovalStatus,
    IncidentRecoveryState,
    PlanStatus,
    PreconditionStatus,
    RecoveryPlan,
)
from traceguard.recovery.planner import verify_plan_integrity
from traceguard.recovery.preconditions import revalidate_plan_preconditions
from traceguard.streaming.models import EventType
from traceguard.streaming.service import emit_traceguard_event


class ApprovalError(ValueError):
    """Raised when plan approval or verification violates safety/immutability rules."""


class ApprovalManager:
    """Validates explicit human authorization phrases, expiry, & plan hash bindings."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.recovery_repo = RecoveryMetadataRepository(config.storage.metadata_db)

    @staticmethod
    def expected_phrase(plan_id: str) -> str:
        return f"APPROVE PLAN {plan_id}"

    def approve_plan(
        self,
        plan: RecoveryPlan,
        *,
        operator_label: str,
        approval_phrase: str,
    ) -> ApprovalRecord:
        """Record an explicit single-use approval if preconditions, expiry, & hash are valid."""
        clean_op = operator_label.strip()
        if not clean_op:
            raise ApprovalError("Operator label must be non-empty.")

        expected = self.expected_phrase(plan.plan_id)
        if approval_phrase.strip() != expected:
            raise ApprovalError(f"Invalid approval phrase. Exact phrase required: '{expected}'.")

        # Reject modified/tampered or unsupported plans
        if not verify_plan_integrity(plan):
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.STALE)
            raise ApprovalError(
                f"Plan '{plan.plan_id}' hash mismatch detected; create a fresh recovery plan."
            )

        if plan.plan_status in {
            PlanStatus.MANUAL_INTERVENTION_REQUIRED,
            PlanStatus.RECOVERY_NOT_SUPPORTED,
            PlanStatus.COMPLETED,
            PlanStatus.EXECUTING,
            PlanStatus.STALE,
            PlanStatus.EXPIRED,
        }:
            raise ApprovalError(
                f"Plan '{plan.plan_id}' cannot be approved in status '{plan.plan_status.value}'."
            )

        now = datetime.now(UTC)
        exp = datetime.fromisoformat(plan.expiration_timestamp.replace("Z", "+00:00"))
        if now > exp:
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.EXPIRED)
            raise ApprovalError(
                f"Plan '{plan.plan_id}' expired at {plan.expiration_timestamp}; create a new plan."
            )

        existing = self.recovery_repo.get_latest_approval(plan.plan_id)
        if existing is not None and existing.approval_status == ApprovalStatus.CONSUMED:
            raise ApprovalError(
                f"Approval '{existing.approval_id}' was already consumed; plans are single-use."
            )

        # Mandatory pre-approval revalidation (blocks STALE / failed mandatory preconditions)
        fresh = revalidate_plan_preconditions(self.config, plan)
        if fresh.stale_reason:
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.STALE)
            raise ApprovalError(f"Plan '{plan.plan_id}' is STALE: {fresh.stale_reason}")
        if fresh.overall_status == PreconditionStatus.FAILED:
            failed_msgs = "; ".join(
                c.message for c in fresh.checks if c.status == PreconditionStatus.FAILED
            )
            raise ApprovalError(
                f"Cannot approve plan with failed mandatory preconditions: {failed_msgs}"
            )

        record = ApprovalRecord(
            approval_id=f"appr-{uuid.uuid4().hex[:10]}",
            plan_id=plan.plan_id,
            operator_label=clean_op,
            approval_phrase=approval_phrase.strip(),
            approval_timestamp=now.isoformat(),
            expiration_timestamp=plan.expiration_timestamp,
            plan_hash=plan.plan_hash,
            approval_status=ApprovalStatus.APPROVED,
            identity_authenticated=False,
            notes=(
                "Explicit local operator confirmation recorded; no external identity "
                "authentication service is configured in local mode."
            ),
        )
        self.recovery_repo.record_approval(record)
        self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.APPROVED)
        self.recovery_repo.transition_incident_state(
            plan.incident_id,
            IncidentRecoveryState.AWAITING_APPROVAL,
            actor_label=clean_op,
            plan_id=plan.plan_id,
            reason=f"Operator '{clean_op}' approved plan {plan.plan_id} ({record.approval_id}).",
        )
        self.recovery_repo.record_audit_event(
            event_type="PLAN_APPROVED",
            actor_label=clean_op,
            incident_id=plan.incident_id,
            plan_id=plan.plan_id,
            approval_id=record.approval_id,
            to_state=ApprovalStatus.APPROVED.value,
            details={"plan_hash": plan.plan_hash},
        )
        emit_traceguard_event(
            self.config,
            event_type=EventType.RECOVERY_PLAN_APPROVED,
            event_source="traceguard.recovery.approval",
            pipeline_name=plan.affected_pipeline,
            incident_id=plan.incident_id,
            execution_provenance=plan.execution_provenance,
            business_data_provenance=plan.business_data_provenance,
            correlation_id=plan.incident_id,
            payload={
                "plan_id": plan.plan_id,
                "plan_hash": plan.plan_hash,
                "recovery_action": plan.recovery_action.value,
                "approval_id": record.approval_id,
                "operator_label": clean_op,
            },
        )
        return record

    def validate_for_execution(self, plan: RecoveryPlan) -> ApprovalRecord:
        """Verify an active, unconsumed, non-expired, hash-matching approval before execution."""
        approval = self.recovery_repo.get_latest_approval(plan.plan_id)
        if approval is None:
            raise ApprovalError(
                f"Plan '{plan.plan_id}' has no recorded approval. Explicit human approval required."
            )
        if approval.approval_status == ApprovalStatus.CONSUMED:
            raise ApprovalError(
                f"Approval '{approval.approval_id}' has already been executed once "
                "(single-use enforcement)."
            )
        if approval.approval_status != ApprovalStatus.APPROVED:
            raise ApprovalError(
                f"Approval '{approval.approval_id}' is in non-executable status "
                f"'{approval.approval_status.value}'."
            )
        if not verify_plan_integrity(plan) or approval.plan_hash != plan.plan_hash:
            self.recovery_repo.update_approval_status(
                approval.approval_id, ApprovalStatus.INVALIDATED
            )
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.STALE)
            raise ApprovalError(
                f"Plan hash mismatch on '{plan.plan_id}' — previous approval invalidated."
            )

        now = datetime.now(UTC)
        exp = datetime.fromisoformat(plan.expiration_timestamp.replace("Z", "+00:00"))
        if now > exp:
            self.recovery_repo.update_approval_status(approval.approval_id, ApprovalStatus.EXPIRED)
            self.recovery_repo.update_plan_status(plan.plan_id, PlanStatus.EXPIRED)
            raise ApprovalError(f"Plan '{plan.plan_id}' expired at {plan.expiration_timestamp}.")
        return approval
