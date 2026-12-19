"""Pydantic domain schemas and enums for Phase 5 deterministic recovery & replay."""

from __future__ import annotations

from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class RecoveryAction(StrEnum):
    """Strictly allowlisted recovery handlers (no arbitrary commands permitted)."""

    RETRY_PIPELINE = "RETRY_PIPELINE"
    REPLAY_FROM_RAW = "REPLAY_FROM_RAW"
    REPROCESS_DOWNSTREAM = "REPROCESS_DOWNSTREAM"
    RESTORE_PREVIOUS_VALID_VERSION = "RESTORE_PREVIOUS_VALID_VERSION"
    REVALIDATE_DATASET = "REVALIDATE_DATASET"
    RECONCILE_OUTPUT = "RECONCILE_OUTPUT"


class PreconditionStatus(StrEnum):
    """Aggregate result of precondition validation."""

    PASSED = "PASSED"
    FAILED = "FAILED"
    NEEDS_MANUAL_REVIEW = "NEEDS_MANUAL_REVIEW"


class PlanStatus(StrEnum):
    """Lifecycle status of an immutable recovery plan."""

    DRAFT = "DRAFT"
    DRY_RUN_READY = "DRY_RUN_READY"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    APPROVED = "APPROVED"
    EXECUTING = "EXECUTING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    STALE = "STALE"
    EXPIRED = "EXPIRED"
    MANUAL_INTERVENTION_REQUIRED = "MANUAL_INTERVENTION_REQUIRED"
    RECOVERY_NOT_SUPPORTED = "RECOVERY_NOT_SUPPORTED"


class ApprovalStatus(StrEnum):
    """Explicit human approval state bound to a plan hash."""

    APPROVED = "APPROVED"
    CONSUMED = "CONSUMED"
    EXPIRED = "EXPIRED"
    INVALIDATED = "INVALIDATED"
    REJECTED = "REJECTED"


class ExecutionStatus(StrEnum):
    """Execution lifecycle state for recovery runs and individual steps."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    VALIDATION_FAILED = "VALIDATION_FAILED"
    ROLLED_BACK = "ROLLED_BACK"
    BLOCKED = "BLOCKED"
    MANUAL_INTERVENTION_REQUIRED = "MANUAL_INTERVENTION_REQUIRED"
    RECOVERY_NOT_SUPPORTED = "RECOVERY_NOT_SUPPORTED"


class ReconciliationStatus(StrEnum):
    """Post-recovery verification outcome."""

    VALIDATED = "VALIDATED"
    VALIDATION_FAILED = "VALIDATION_FAILED"
    PARTIAL = "PARTIAL"
    NOT_RUN = "NOT_RUN"


class IncidentRecoveryState(StrEnum):
    """Fine-grained incident recovery lifecycle states synced with incidents.recovery_state."""

    OPEN = "OPEN"
    INVESTIGATION_COMPLETE = "INVESTIGATION_COMPLETE"
    RECOVERY_PLANNED = "RECOVERY_PLANNED"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    RECOVERY_RUNNING = "RECOVERY_RUNNING"
    RECOVERY_FAILED = "RECOVERY_FAILED"
    RECOVERY_VALIDATION_FAILED = "RECOVERY_VALIDATION_FAILED"
    RECOVERED = "RECOVERED"
    CLOSED = "CLOSED"


class PreconditionCheck(BaseModel):
    """Single deterministic check evaluated before planning and again before execution."""

    check_name: str
    status: PreconditionStatus
    mandatory: bool = True
    message: str
    observed_value: str | None = None
    expected_value: str | None = None


class PreconditionReport(BaseModel):
    """Full precondition evaluation result across all mandatory and advisory checks."""

    overall_status: PreconditionStatus
    checks: list[PreconditionCheck] = Field(default_factory=list)
    source_fingerprints: dict[str, str | None] = Field(default_factory=dict)
    schema_fingerprints: dict[str, str | None] = Field(default_factory=dict)
    unsupported_reason: str | None = None
    stale_reason: str | None = None
    evaluated_at: str


class RecoveryPlanStep(BaseModel):
    """Deterministic ordered execution step inside an approved recovery plan."""

    step_index: int
    step_name: str
    action_type: str
    target_pipeline: str | None = None
    target_dataset: str | None = None
    description: str
    parameters: dict[str, Any] = Field(default_factory=dict)


class RecoveryPlan(BaseModel):
    """Immutable hashed recovery plan requiring explicit human approval prior to execution."""

    plan_id: str
    incident_id: str
    recovery_action: RecoveryAction
    affected_pipeline: str
    affected_datasets: list[str] = Field(default_factory=list)
    execution_order: list[str] = Field(default_factory=list)
    input_dataset_versions: dict[str, str | None] = Field(default_factory=dict)
    expected_output_datasets: list[str] = Field(default_factory=list)
    output_backup_requirements: list[str] = Field(default_factory=list)
    preconditions: PreconditionReport
    steps: list[RecoveryPlanStep] = Field(default_factory=list)
    validation_steps: list[str] = Field(default_factory=list)
    execution_provenance: str = "OBSERVED_LOCAL_EXECUTION"
    business_data_provenance: str = "SYNTHETIC_DEMO"
    generated_timestamp: str
    expiration_timestamp: str
    plan_hash: str
    plan_status: PlanStatus = PlanStatus.DRAFT
    risk_level: str = "MEDIUM"
    unsupported_operations: list[str] = Field(default_factory=list)
    estimated_impact: str = ""
    replay_window_start: str | None = None
    replay_window_end: str | None = None
    target_restore_version_id: str | None = None
    config_hash: str = ""
    source_fingerprints: dict[str, str | None] = Field(default_factory=dict)
    schema_fingerprints: dict[str, str | None] = Field(default_factory=dict)
    ai_advisory_summary: str | None = None


class DryRunPreview(BaseModel):
    """Read-only preview clearly tagged DRY_RUN_ONLY with zero business data mutation."""

    dry_run_id: str
    mode: str = "DRY_RUN_ONLY"
    plan_id: str
    plan_hash: str
    recovery_action: RecoveryAction
    input_datasets: list[str] = Field(default_factory=list)
    current_versions: dict[str, str | None] = Field(default_factory=dict)
    expected_output_datasets: list[str] = Field(default_factory=list)
    downstream_dependencies: list[str] = Field(default_factory=list)
    execution_order: list[str] = Field(default_factory=list)
    backup_requirements: list[str] = Field(default_factory=list)
    validation_steps: list[str] = Field(default_factory=list)
    potentially_modified_files: list[str] = Field(default_factory=list)
    expected_outcome: str
    passed_preconditions: list[PreconditionCheck] = Field(default_factory=list)
    failed_preconditions: list[PreconditionCheck] = Field(default_factory=list)
    manual_review_preconditions: list[PreconditionCheck] = Field(default_factory=list)
    risk_level: str
    fingerprint_snapshot: dict[str, str | None] = Field(default_factory=dict)
    executed_at: str


class ApprovalRecord(BaseModel):
    """Explicit single-use operator authorization bound to an immutable plan hash."""

    approval_id: str
    plan_id: str
    operator_label: str
    approval_phrase: str
    approval_timestamp: str
    expiration_timestamp: str
    plan_hash: str
    approval_status: ApprovalStatus = ApprovalStatus.APPROVED
    identity_authenticated: bool = False
    notes: str = "Local operator confirmation without external SSO/auth."


class ReconciliationCheck(BaseModel):
    """Single comparison performed during output reconciliation."""

    metric_name: str
    status: str  # PASS | FAIL | WARN | INFO
    observed_value: str
    expected_value: str
    details: str


class ReconciliationResult(BaseModel):
    """Full post-recovery dataset & business-invariant reconciliation verdict."""

    status: ReconciliationStatus
    dataset_id: str
    checks: list[ReconciliationCheck] = Field(default_factory=list)
    record_count: int = 0
    schema_fingerprint: str | None = None
    content_fingerprint: str | None = None
    null_percentage: float = 0.0
    duplicate_percentage: float = 0.0
    failed_quality_checks: int = 0
    summary: str = ""


class RecoveryStepResult(BaseModel):
    """Persisted audit record for one step within a recovery execution."""

    step_result_id: str
    execution_id: str
    step_index: int
    step_name: str
    status: ExecutionStatus
    started_at: str
    completed_at: str | None = None
    details: str = ""
    artifacts: dict[str, Any] = Field(default_factory=dict)


class RecoveryExecutionRecord(BaseModel):
    """Top-level record of a recovery execution."""

    execution_id: str
    plan_id: str
    approval_id: str
    incident_id: str
    pipeline_name: str
    action_type: RecoveryAction
    idempotency_key: str
    plan_hash: str
    execution_status: ExecutionStatus
    reconciliation_status: ReconciliationStatus = ReconciliationStatus.NOT_RUN
    started_timestamp: str
    completed_timestamp: str | None = None
    input_versions_json: dict[str, Any] = Field(default_factory=dict)
    output_versions_json: dict[str, Any] = Field(default_factory=dict)
    backup_locations: list[str] = Field(default_factory=list)
    validation_results: list[dict[str, Any]] = Field(default_factory=list)
    step_results: list[RecoveryStepResult] = Field(default_factory=list)
    error_message: str | None = None
    execution_provenance: str = "OBSERVED_LOCAL_EXECUTION"
    business_data_provenance: str = "SYNTHETIC_DEMO"


class AIAdvisoryRecommendation(BaseModel):
    """Normalized read-only advisory from AI investigations (never authoritative)."""

    source_investigation_id: str | None = None
    proposed_action: RecoveryAction | None = None
    raw_recommendation_text: str | None = None
    rationale: str = ""
    warnings: list[str] = Field(default_factory=list)
