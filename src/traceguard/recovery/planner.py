"""Deterministic recovery planner collecting Phase 1-4 evidence & computing plan hashes."""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.graph import LineageGraph
from traceguard.metadata.ai_repository import AIMetadataRepository
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.ml_repository import AnomalyMetadataRepository
from traceguard.metadata.repository import MetadataRepository
from traceguard.pipelines.runner import resolve_execution_order
from traceguard.recovery.audit import RecoveryMetadataRepository
from traceguard.recovery.models import (
    AIAdvisoryRecommendation,
    IncidentRecoveryState,
    PlanStatus,
    PreconditionStatus,
    RecoveryAction,
    RecoveryPlan,
    RecoveryPlanStep,
)
from traceguard.recovery.preconditions import validate_recovery_preconditions
from traceguard.recovery.registry import RecoveryNotSupportedError, get_registered_action


def compute_config_hash(config: TraceGuardConfig) -> str:
    """Compute a deterministic hash of relevant pipeline & quality configurations."""
    payload = {
        "pipelines": {
            k: v.model_dump() for k, v in sorted(config.pipelines_config.pipelines.items())
        },
        "quality": {k: v.model_dump() for k, v in sorted(config.quality_config.datasets.items())},
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode("utf-8")).hexdigest()[:16]


def compute_plan_hash(plan_core: dict[str, Any]) -> str:
    """Compute deterministic SHA-256 hash over immutable recovery plan properties."""
    serialized = json.dumps(plan_core, sort_keys=True, default=str)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def extract_ai_recovery_advisory(
    config: TraceGuardConfig,
    incident_id: str,
) -> AIAdvisoryRecommendation | None:
    """Read-only lookup of latest Phase 4 AI investigation advisory without calling Ollama."""
    ai_repo = AIMetadataRepository(config.storage.metadata_db)
    rows = ai_repo.list_investigations(incident_id=incident_id, limit=5)
    completed = next((r for r in rows if r.get("structured_response")), None)
    if completed is None:
        return None

    resp = completed["structured_response"] or {}
    checks = resp.get("recommended_checks") or []
    summary = str(resp.get("investigation_summary") or "")
    combined_text = " ".join(
        [summary, *[f"{c.get('action', '')} {c.get('rationale', '')}" for c in checks]]
    ).lower()

    proposed: RecoveryAction | None = None
    for act in RecoveryAction:
        if act.value.lower() in combined_text:
            proposed = act
            break
    if proposed is None:
        if "replay" in combined_text or "raw" in combined_text:
            proposed = RecoveryAction.REPLAY_FROM_RAW
        elif "restore" in combined_text or "previous" in combined_text:
            proposed = RecoveryAction.RESTORE_PREVIOUS_VALID_VERSION
        elif "downstream" in combined_text:
            proposed = RecoveryAction.REPROCESS_DOWNSTREAM
        elif "revalidate" in combined_text:
            proposed = RecoveryAction.REVALIDATE_DATASET
        elif "reconcile" in combined_text:
            proposed = RecoveryAction.RECONCILE_OUTPUT

    return AIAdvisoryRecommendation(
        source_investigation_id=str(completed["investigation_id"]),
        proposed_action=proposed,
        raw_recommendation_text=summary[:300],
        rationale=(
            f"Advisory extracted from AI investigation {completed['investigation_id']} "
            "(subject to deterministic planner validation)."
        ),
    )


class RecoveryPlanner:
    """Builds hashed, immutable, precondition-verified recovery plans."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.meta_repo = MetadataRepository(config.storage.metadata_db)
        self.ml_repo = AnomalyMetadataRepository(config.storage.metadata_db)
        self.lineage_repo = LineageMetadataRepository(config.storage.metadata_db)
        self.recovery_repo = RecoveryMetadataRepository(config.storage.metadata_db)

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
        """Create and persist a hashed recovery plan from Phase 1-4 operational evidence."""
        spec = get_registered_action(action)  # raises RecoveryNotSupportedError if un-allowlisted

        incidents = self.meta_repo.list_incidents(limit=1000)
        inc = next((i for i in incidents if i["incident_id"] == incident_id), None)
        if inc is None:
            raise ValueError(f"Incident not found: {incident_id}")

        pipe_name = affected_pipeline or str(inc["pipeline_name"])
        if pipe_name not in self.config.pipelines_config.pipelines:
            raise ValueError(f"Unknown pipeline '{pipe_name}'.")

        pcfg = self.config.pipelines_config.pipelines[pipe_name]
        ev_dict = inc.get("evidence") or {}
        exec_prov = str(
            ev_dict.get(
                "execution_provenance",
                self.config.anomaly_config.provenance.execution_observation_provenance.value,
            )
        )
        biz_prov = str(
            ev_dict.get(
                "business_data_provenance",
                self.config.anomaly_config.provenance.business_data_provenance.value,
            )
        )

        # Collect downstream execution order cleanly from topological order
        full_order = resolve_execution_order(self.config.pipelines_config.pipelines)
        graph = LineageGraph.from_repository(self.lineage_repo)
        downstream_pipes = {
            str(n["label"])
            for n in graph.downstream(f"pipeline:{pipe_name}")
            if n["node_type"] == "PIPELINE"
        }

        if spec.action == RecoveryAction.REPROCESS_DOWNSTREAM:
            if downstream_pipes:
                exec_order = [p for p in full_order if p in downstream_pipes]
            else:
                exec_order = [pipe_name]
        elif spec.action in {RecoveryAction.RETRY_PIPELINE, RecoveryAction.REPLAY_FROM_RAW}:
            exec_order = [p for p in full_order if p == pipe_name or p in downstream_pipes]
        else:
            exec_order = [pipe_name]

        # Collect affected & expected output datasets across execution order
        affected_datasets: list[str] = []
        expected_outputs: list[str] = []
        backup_reqs: list[str] = []
        input_versions: dict[str, str | None] = {}

        for p_item in exec_order:
            p_def = self.config.pipelines_config.pipelines[p_item]
            if p_def.source_file:
                raw_ds = f"raw.{p_def.dataset_name}"
                lv = self.lineage_repo.get_latest_valid_version(raw_ds)
                input_versions[raw_ds] = str(lv["dataset_version_id"]) if lv else None
            for dep in p_def.depends_on:
                dep_def = self.config.pipelines_config.pipelines[dep]
                if dep_def.silver_file:
                    s_ds = f"silver.{dep_def.dataset_name}"
                    lv = self.lineage_repo.get_latest_valid_version(s_ds)
                    input_versions[s_ds] = str(lv["dataset_version_id"]) if lv else None

            for ds_out in (
                ([f"bronze.{p_def.dataset_name}"] if p_def.bronze_file else [])
                + ([f"silver.{p_def.dataset_name}"] if p_def.silver_file else [])
                + ([f"gold.{p_def.dataset_name}"] if p_def.gold_file else [])
            ):
                if ds_out not in expected_outputs:
                    expected_outputs.append(ds_out)
                if ds_out not in affected_datasets:
                    affected_datasets.append(ds_out)
                if spec.requires_backup and ds_out not in backup_reqs:
                    backup_reqs.append(ds_out)

        if target_dataset_id:
            if spec.action in {
                RecoveryAction.RESTORE_PREVIOUS_VALID_VERSION,
                RecoveryAction.REVALIDATE_DATASET,
                RecoveryAction.RECONCILE_OUTPUT,
            }:
                affected_datasets = [target_dataset_id]
                expected_outputs = [target_dataset_id]
                backup_reqs = [target_dataset_id] if spec.requires_backup else []
            elif target_dataset_id not in affected_datasets:
                affected_datasets.insert(0, target_dataset_id)

        if (
            spec.action == RecoveryAction.RESTORE_PREVIOUS_VALID_VERSION
            and not target_restore_version_id
        ):
            ds_lookup = target_dataset_id or (
                f"gold.{pcfg.dataset_name}" if pcfg.gold_file else f"silver.{pcfg.dataset_name}"
            )
            lv_valid = self.lineage_repo.get_latest_valid_version(ds_lookup)
            if lv_valid:
                target_restore_version_id = str(lv_valid["dataset_version_id"])

        preconds = validate_recovery_preconditions(
            config=self.config,
            incident_id=incident_id,
            action=spec.action,
            pipeline_name=pipe_name,
            target_dataset_id=target_dataset_id
            or (affected_datasets[0] if affected_datasets else None),
            target_restore_version_id=target_restore_version_id,
            replay_window_start=replay_window_start,
            replay_window_end=replay_window_end,
        )

        # Read-only AI advisory note + ML anomaly count context
        advisory = extract_ai_recovery_advisory(self.config, incident_id)
        ml_count = sum(
            1
            for s in self.ml_repo.list_anomaly_scores(anomalies_only=True, limit=50)
            if s.get("incident_id") == incident_id or s.get("source_run_id") == inc["run_id"]
        )

        # Deterministic steps list
        steps: list[RecoveryPlanStep] = []
        if spec.requires_backup:
            steps.append(
                RecoveryPlanStep(
                    step_index=len(steps) + 1,
                    step_name="prepare_backups",
                    action_type="BACKUP",
                    target_pipeline=pipe_name,
                    description=f"Archive current active artifacts for {backup_reqs}.",
                )
            )

        if spec.action in {
            RecoveryAction.RETRY_PIPELINE,
            RecoveryAction.REPLAY_FROM_RAW,
            RecoveryAction.REPROCESS_DOWNSTREAM,
        }:
            for p_item in exec_order:
                steps.append(
                    RecoveryPlanStep(
                        step_index=len(steps) + 1,
                        step_name=f"staged_run_{p_item}",
                        action_type=spec.action.value,
                        target_pipeline=p_item,
                        description=f"Run '{p_item}' deterministically inside isolated staging.",
                        parameters={
                            "window_start": replay_window_start,
                            "window_end": replay_window_end,
                        },
                    )
                )
        elif spec.action == RecoveryAction.RESTORE_PREVIOUS_VALID_VERSION:
            ds_restore = target_dataset_id or (
                f"gold.{pcfg.dataset_name}" if pcfg.gold_file else f"silver.{pcfg.dataset_name}"
            )
            steps.append(
                RecoveryPlanStep(
                    step_index=len(steps) + 1,
                    step_name="stage_restore_artifact",
                    action_type=spec.action.value,
                    target_pipeline=pipe_name,
                    target_dataset=ds_restore,
                    description=(
                        f"Stage and validate verified artifact version "
                        f"'{target_restore_version_id}' for '{ds_restore}'."
                    ),
                    parameters={"version_id": target_restore_version_id},
                )
            )
        else:
            steps.append(
                RecoveryPlanStep(
                    step_index=len(steps) + 1,
                    step_name=spec.action.value.lower(),
                    action_type=spec.action.value,
                    target_pipeline=pipe_name,
                    target_dataset=affected_datasets[0] if affected_datasets else None,
                    description=spec.description,
                )
            )

        steps.append(
            RecoveryPlanStep(
                step_index=len(steps) + 1,
                step_name="validate_and_reconcile",
                action_type="RECONCILE",
                target_pipeline=pipe_name,
                description="Execute DataQualityEngine checks & logical business reconciliation.",
            )
        )
        if spec.modifies_business_outputs:
            steps.append(
                RecoveryPlanStep(
                    step_index=len(steps) + 1,
                    step_name="atomic_promote_and_update_lineage",
                    action_type="PROMOTE",
                    target_pipeline=pipe_name,
                    description="Atomically promote validated staging outputs and record lineage.",
                )
            )

        unsupported_ops: list[str] = []
        plan_status = PlanStatus.DRAFT
        if preconds.unsupported_reason == "RECOVERY_NOT_SUPPORTED":
            plan_status = PlanStatus.RECOVERY_NOT_SUPPORTED
            unsupported_ops.append(f"{spec.action.value} unavailable under current conditions.")
        elif preconds.overall_status == PreconditionStatus.FAILED:
            plan_status = PlanStatus.MANUAL_INTERVENTION_REQUIRED
            unsupported_ops.extend(
                c.message for c in preconds.checks if c.status == PreconditionStatus.FAILED
            )

        now = datetime.now(UTC)
        gen_ts = now.isoformat()
        exp_ts = (now + timedelta(minutes=ttl_minutes)).isoformat()
        cfg_hash = compute_config_hash(self.config)
        plan_id = f"rplan-{uuid.uuid4().hex[:10]}"

        plan_core = {
            "incident_id": incident_id,
            "recovery_action": spec.action.value,
            "affected_pipeline": pipe_name,
            "affected_datasets": affected_datasets,
            "execution_order": exec_order,
            "input_dataset_versions": input_versions,
            "expected_output_datasets": expected_outputs,
            "target_restore_version_id": target_restore_version_id,
            "replay_window_start": replay_window_start,
            "replay_window_end": replay_window_end,
            "source_fingerprints": preconds.source_fingerprints,
            "schema_fingerprints": preconds.schema_fingerprints,
            "config_hash": cfg_hash,
            "steps": [s.model_dump() for s in steps],
        }
        plan_hash = compute_plan_hash(plan_core)

        validation_steps = [
            "Pre-execution fingerprint & precondition revalidation",
            "DataQualityEngine schema, null, duplicate, uniqueness, range & row-count checks",
            "Logical ReconciliationEngine & Gold invariant check",
        ]
        plan = RecoveryPlan(
            plan_id=plan_id,
            incident_id=incident_id,
            recovery_action=spec.action,
            affected_pipeline=pipe_name,
            affected_datasets=affected_datasets,
            execution_order=exec_order,
            input_dataset_versions=input_versions,
            expected_output_datasets=expected_outputs,
            output_backup_requirements=backup_reqs,
            preconditions=preconds,
            steps=steps,
            validation_steps=validation_steps,
            execution_provenance=exec_prov,
            business_data_provenance=biz_prov,
            generated_timestamp=gen_ts,
            expiration_timestamp=exp_ts,
            plan_hash=plan_hash,
            plan_status=plan_status,
            risk_level=spec.risk_level,
            unsupported_operations=unsupported_ops,
            estimated_impact=(
                f"Affects {len(expected_outputs)} dataset(s) across {len(exec_order)} pipeline(s); "
                f"correlated_ml_anomalies={ml_count}."
            ),
            replay_window_start=replay_window_start,
            replay_window_end=replay_window_end,
            target_restore_version_id=target_restore_version_id,
            config_hash=cfg_hash,
            source_fingerprints=preconds.source_fingerprints,
            schema_fingerprints=preconds.schema_fingerprints,
            ai_advisory_summary=advisory.raw_recommendation_text if advisory else None,
        )
        self.recovery_repo.save_plan(plan)
        self.recovery_repo.record_audit_event(
            event_type="PLAN_CREATED",
            actor_label=operator_label,
            incident_id=incident_id,
            plan_id=plan_id,
            to_state=plan_status.value,
            details={
                "action": spec.action.value,
                "plan_hash": plan_hash,
                "precondition_status": preconds.overall_status.value,
            },
        )
        if plan_status == PlanStatus.DRAFT:
            self.recovery_repo.transition_incident_state(
                incident_id,
                IncidentRecoveryState.RECOVERY_PLANNED,
                actor_label=operator_label,
                plan_id=plan_id,
                reason=f"Created recovery plan {plan_id} ({spec.action.value}).",
            )
        return plan


def verify_plan_integrity(plan: RecoveryPlan) -> bool:
    """Verify that stored plan properties still match its deterministic SHA-256 ``plan_hash``."""
    plan_core = {
        "incident_id": plan.incident_id,
        "recovery_action": plan.recovery_action.value,
        "affected_pipeline": plan.affected_pipeline,
        "affected_datasets": plan.affected_datasets,
        "execution_order": plan.execution_order,
        "input_dataset_versions": plan.input_dataset_versions,
        "expected_output_datasets": plan.expected_output_datasets,
        "target_restore_version_id": plan.target_restore_version_id,
        "replay_window_start": plan.replay_window_start,
        "replay_window_end": plan.replay_window_end,
        "source_fingerprints": plan.source_fingerprints,
        "schema_fingerprints": plan.schema_fingerprints,
        "config_hash": plan.config_hash,
        "steps": [s.model_dump() for s in plan.steps],
    }
    return compute_plan_hash(plan_core) == plan.plan_hash


def get_unsupported_action_response(action: str) -> RecoveryNotSupportedError:
    """Explicit helper validating unsupported action rejection."""
    return RecoveryNotSupportedError(
        "RECOVERY_NOT_SUPPORTED",
        f"Action '{action}' is not in the allowlisted recovery registry.",
    )
