"""Deterministic precondition validator & TOCTOU staleness detector for recovery plans."""

from __future__ import annotations

import shutil
from datetime import UTC, datetime
from pathlib import Path

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.registry import compute_file_fingerprint, inspect_dataset_file
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.repository import MetadataRepository
from traceguard.pipelines.runner import resolve_execution_order
from traceguard.quality.models import CheckStatus
from traceguard.recovery.audit import RecoveryMetadataRepository
from traceguard.recovery.models import (
    PreconditionCheck,
    PreconditionReport,
    PreconditionStatus,
    RecoveryAction,
    RecoveryPlan,
)
from traceguard.recovery.registry import (
    RecoveryNotSupportedError,
    ensure_approved_storage_path,
    get_registered_action,
)


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def resolve_restore_artifact(
    *,
    dataset_id: str,
    version_id: str,
    config: TraceGuardConfig,
    lineage_repo: LineageMetadataRepository,
    recovery_repo: RecoveryMetadataRepository,
) -> tuple[Path | None, dict | None, str]:
    """Locate and verify the physical artifact & fingerprint for ``version_id``."""
    versions = lineage_repo.list_dataset_versions(dataset_id, limit=100)
    ver_row = next((v for v in versions if v["dataset_version_id"] == version_id), None)
    if ver_row is None:
        return None, None, f"Dataset version '{version_id}' not found for '{dataset_id}'."
    if ver_row["version_status"] != "VALID":
        return (
            None,
            ver_row,
            f"Version '{version_id}' status is '{ver_row['version_status']}', not VALID.",
        )

    expected_fp = ver_row.get("content_fingerprint")
    candidates: list[Path] = []
    for art in recovery_repo.list_artifacts(dataset_id=dataset_id, dataset_version_id=version_id):
        if art.get("file_path"):
            p = Path(str(art["file_path"]))
            candidates.append(p if p.is_absolute() else (config.project_root / p))

    if ver_row.get("file_path"):
        fp = Path(str(ver_row["file_path"]))
        candidates.append(fp if fp.is_absolute() else (config.project_root / fp))

    for cand in candidates:
        try:
            approved = ensure_approved_storage_path(cand, config)
        except PermissionError:
            continue
        if approved.is_file():
            actual_fp = compute_file_fingerprint(approved)
            if expected_fp and actual_fp != expected_fp:
                continue
            return approved, ver_row, "Physical artifact and fingerprint verified."

    return (
        None,
        ver_row,
        f"No verified physical artifact matching fingerprint '{expected_fp}' exists for "
        f"version '{version_id}' (file may have been overwritten without an archived copy).",
    )


def _inspect_pipeline_paths(config: TraceGuardConfig, pipeline_name: str) -> dict[str, Path]:
    pcfg = config.pipelines_config.pipelines[pipeline_name]
    paths: dict[str, Path] = {}
    if pcfg.source_file:
        paths[f"raw.{pcfg.dataset_name}"] = config.storage.raw_dir / pcfg.source_file
    if pcfg.bronze_file:
        paths[f"bronze.{pcfg.dataset_name}"] = config.storage.bronze_dir / pcfg.bronze_file
    if pcfg.silver_file:
        paths[f"silver.{pcfg.dataset_name}"] = config.storage.silver_dir / pcfg.silver_file
    if pcfg.quarantine_file:
        paths[f"quarantine.{pcfg.dataset_name}"] = (
            config.storage.quarantine_dir / pcfg.quarantine_file
        )
    if pcfg.gold_file:
        paths[f"gold.{pcfg.dataset_name}"] = config.storage.gold_dir / pcfg.gold_file
    return paths


def validate_recovery_preconditions(
    *,
    config: TraceGuardConfig,
    incident_id: str,
    action: RecoveryAction | str,
    pipeline_name: str | None = None,
    target_dataset_id: str | None = None,
    target_restore_version_id: str | None = None,
    replay_window_start: str | None = None,
    replay_window_end: str | None = None,
    expected_source_fingerprints: dict[str, str | None] | None = None,
    expected_schema_fingerprints: dict[str, str | None] | None = None,
) -> PreconditionReport:
    """Validate all 15 deterministic safety, provenance, schema, & path preconditions."""
    meta_repo = MetadataRepository(config.storage.metadata_db)
    lineage_repo = LineageMetadataRepository(config.storage.metadata_db)
    recovery_repo = RecoveryMetadataRepository(config.storage.metadata_db)
    checks: list[PreconditionCheck] = []
    source_fps: dict[str, str | None] = {}
    schema_fps: dict[str, str | None] = {}
    unsupported_reason: str | None = None
    stale_reasons: list[str] = []

    # 13. Recovery action supported
    try:
        spec = get_registered_action(action)
        checks.append(
            PreconditionCheck(
                check_name="recovery_action_allowlisted",
                status=PreconditionStatus.PASSED,
                message=f"Action '{spec.action.value}' is registered.",
            )
        )
        resolved_action = spec.action
    except RecoveryNotSupportedError as exc:
        checks.append(
            PreconditionCheck(
                check_name="recovery_action_allowlisted",
                status=PreconditionStatus.FAILED,
                message=str(exc),
            )
        )
        return PreconditionReport(
            overall_status=PreconditionStatus.FAILED,
            checks=checks,
            unsupported_reason=exc.code,
            evaluated_at=_utc_now_iso(),
        )

    # 1. Incident exists & 2. Eligibility
    incidents = meta_repo.list_incidents(limit=1000)
    inc = next((i for i in incidents if i["incident_id"] == incident_id), None)
    if inc is None:
        checks.append(
            PreconditionCheck(
                check_name="incident_exists",
                status=PreconditionStatus.FAILED,
                message=f"Incident '{incident_id}' not found.",
            )
        )
        return PreconditionReport(
            overall_status=PreconditionStatus.FAILED,
            checks=checks,
            evaluated_at=_utc_now_iso(),
        )
    checks.append(
        PreconditionCheck(
            check_name="incident_exists",
            status=PreconditionStatus.PASSED,
            message=f"Incident '{incident_id}' ({inc['incident_type']}) found.",
        )
    )

    rec_state = str(inc.get("recovery_state") or "OPEN")
    if spec.modifies_business_outputs and rec_state in {"RECOVERED", "CLOSED"}:
        checks.append(
            PreconditionCheck(
                check_name="incident_eligibility",
                status=PreconditionStatus.NEEDS_MANUAL_REVIEW,
                mandatory=True,
                message=f"Incident '{incident_id}' is already in state '{rec_state}'.",
            )
        )
    else:
        checks.append(
            PreconditionCheck(
                check_name="incident_eligibility",
                status=PreconditionStatus.PASSED,
                message=f"Incident eligible (current recovery_state={rec_state}).",
            )
        )

    # 12. Provenance preservation & support check
    ev_dict = inc.get("evidence") or {}
    exec_prov = str(
        ev_dict.get(
            "execution_provenance",
            config.anomaly_config.provenance.execution_observation_provenance.value,
        )
    )
    if spec.modifies_business_outputs and exec_prov == "SIMULATED_TELEMETRY":
        checks.append(
            PreconditionCheck(
                check_name="provenance_supported",
                status=PreconditionStatus.FAILED,
                message=("Cannot execute mutating recovery for SIMULATED_TELEMETRY provenance."),
            )
        )
        unsupported_reason = unsupported_reason or "RECOVERY_NOT_SUPPORTED"
    else:
        checks.append(
            PreconditionCheck(
                check_name="provenance_supported",
                status=PreconditionStatus.PASSED,
                message=f"Provenance '{exec_prov}' validated.",
            )
        )

    # 3. Pipeline exists & 9. Dependencies known
    target_pipe = pipeline_name or str(inc["pipeline_name"])
    if target_pipe not in config.pipelines_config.pipelines:
        checks.append(
            PreconditionCheck(
                check_name="pipeline_exists",
                status=PreconditionStatus.FAILED,
                message=f"Pipeline '{target_pipe}' is not defined in pipelines.yaml.",
            )
        )
        return PreconditionReport(
            overall_status=PreconditionStatus.FAILED,
            checks=checks,
            evaluated_at=_utc_now_iso(),
        )
    checks.append(
        PreconditionCheck(
            check_name="pipeline_exists",
            status=PreconditionStatus.PASSED,
            message=f"Pipeline '{target_pipe}' registered.",
        )
    )

    try:
        topo = resolve_execution_order(config.pipelines_config.pipelines)
        checks.append(
            PreconditionCheck(
                check_name="dependencies_known",
                status=PreconditionStatus.PASSED,
                message=f"Acyclic dependency graph verified: {' -> '.join(topo)}.",
            )
        )
    except Exception as exc:
        checks.append(
            PreconditionCheck(
                check_name="dependencies_known",
                status=PreconditionStatus.FAILED,
                message=f"Dependency graph error: {exc}",
            )
        )

    pcfg = config.pipelines_config.pipelines[target_pipe]
    pipe_paths = _inspect_pipeline_paths(config, target_pipe)

    # Window replay capability check
    if (
        replay_window_start or replay_window_end
    ) and resolved_action == RecoveryAction.REPLAY_FROM_RAW:
        if target_pipe == "customers_ingestion":
            checks.append(
                PreconditionCheck(
                    check_name="partial_window_replay_supported",
                    status=PreconditionStatus.FAILED,
                    message=(
                        "Partial historical window replay is not supported for monolithic "
                        "snapshot pipeline 'customers_ingestion' (RECOVERY_NOT_SUPPORTED)."
                    ),
                )
            )
            unsupported_reason = "RECOVERY_NOT_SUPPORTED"
        else:
            try:
                if replay_window_start and replay_window_end:
                    s_dt = datetime.fromisoformat(replay_window_start.replace("Z", "+00:00"))
                    e_dt = datetime.fromisoformat(replay_window_end.replace("Z", "+00:00"))
                    if e_dt < s_dt:
                        raise ValueError("replay_window_end must be >= replay_window_start")
                checks.append(
                    PreconditionCheck(
                        check_name="partial_window_replay_supported",
                        status=PreconditionStatus.PASSED,
                        message="Historical replay window validated cleanly.",
                    )
                )
            except ValueError as exc:
                checks.append(
                    PreconditionCheck(
                        check_name="partial_window_replay_supported",
                        status=PreconditionStatus.FAILED,
                        message=f"Invalid replay window: {exc}",
                    )
                )

    # 11. Output paths within approved storage
    path_ok = True
    for ds_id, ds_path in pipe_paths.items():
        try:
            ensure_approved_storage_path(ds_path, config)
        except PermissionError as exc:
            path_ok = False
            checks.append(
                PreconditionCheck(
                    check_name=f"approved_path_{ds_id}",
                    status=PreconditionStatus.FAILED,
                    message=str(exc),
                )
            )
    if path_ok:
        checks.append(
            PreconditionCheck(
                check_name="approved_storage_paths",
                status=PreconditionStatus.PASSED,
                message="All pipeline source & output paths reside inside approved project data/.",
            )
        )

    # 4 & 5 & 7 & 8. Source, dataset existence, schema & fingerprint checks
    if resolved_action in {RecoveryAction.RETRY_PIPELINE, RecoveryAction.REPLAY_FROM_RAW}:
        if pcfg.source_file:
            raw_id = f"raw.{pcfg.dataset_name}"
            raw_path = config.storage.raw_dir / pcfg.source_file
            if not raw_path.is_file():
                checks.append(
                    PreconditionCheck(
                        check_name="required_raw_source_exists",
                        status=PreconditionStatus.FAILED,
                        message=(
                            f"Immutable raw source missing: {raw_path}. "
                            "Cannot reconstruct missing records (MANUAL_INTERVENTION_REQUIRED)."
                        ),
                    )
                )
                unsupported_reason = unsupported_reason or "MANUAL_INTERVENTION_REQUIRED"
            else:
                inspected = inspect_dataset_file(raw_path)
                source_fps[raw_id] = inspected.content_fingerprint
                schema_fps[raw_id] = inspected.schema_fingerprint
                checks.append(
                    PreconditionCheck(
                        check_name="required_raw_source_exists",
                        status=PreconditionStatus.PASSED,
                        message=f"Raw CSV present ({inspected.row_count} rows).",
                        observed_value=inspected.content_fingerprint,
                    )
                )
                # Verify raw CSV schema matches configured columns cleanly
                qrules = config.quality_config.datasets.get(pcfg.dataset_name)
                if qrules and inspected.columns:
                    expected_cols = set(qrules.expected_schema.keys())
                    actual_cols = set(inspected.columns)
                    unknown_cols = sorted(actual_cols - expected_cols)
                    missing_req = sorted(set(qrules.required_columns) - actual_cols)
                    if unknown_cols or missing_req:
                        checks.append(
                            PreconditionCheck(
                                check_name="source_schema_matches_config",
                                status=PreconditionStatus.FAILED,
                                message=(
                                    f"Raw source schema mismatch (unknown={unknown_cols}, "
                                    f"missing={missing_req}) — MANUAL_INTERVENTION_REQUIRED."
                                ),
                            )
                        )
                        unsupported_reason = unsupported_reason or "MANUAL_INTERVENTION_REQUIRED"
                    else:
                        # Catch raw type corruption (non-numeric transaction_amount in CSV)
                        import pandas as pd

                        from traceguard.quality.engine import DataQualityEngine

                        sample_df = pd.read_csv(raw_path, nrows=200)
                        _, _, _ = None, None, None
                        q_type_chk = DataQualityEngine()._check_data_types(
                            sample_df, pcfg.dataset_name, qrules, _utc_now_iso()
                        )
                        if q_type_chk.check_status == CheckStatus.FAIL:
                            checks.append(
                                PreconditionCheck(
                                    check_name="source_schema_matches_config",
                                    status=PreconditionStatus.FAILED,
                                    message=(
                                        f"Raw source type corruption: {q_type_chk.failure_message} "
                                        "— MANUAL_INTERVENTION_REQUIRED."
                                    ),
                                )
                            )
                            unsupported_reason = (
                                unsupported_reason or "MANUAL_INTERVENTION_REQUIRED"
                            )
                        else:
                            checks.append(
                                PreconditionCheck(
                                    check_name="source_schema_matches_config",
                                    status=PreconditionStatus.PASSED,
                                    message="Raw source columns & dtypes match quality_rules.yaml.",
                                    observed_value=inspected.schema_fingerprint,
                                )
                            )

    # 10. Upstream dependencies available on disk when pipeline depends_on upstream
    if pcfg.depends_on or resolved_action == RecoveryAction.REPROCESS_DOWNSTREAM:
        deps_to_check = pcfg.depends_on or (
            ["customers_ingestion", "orders_ingestion"]
            if target_pipe == "daily_revenue_mart"
            else []
        )
        missing_ups: list[str] = []
        for dep in deps_to_check:
            dep_cfg = config.pipelines_config.pipelines.get(dep)
            if dep_cfg and dep_cfg.silver_file:
                up_path = config.storage.silver_dir / dep_cfg.silver_file
                up_id = f"silver.{dep_cfg.dataset_name}"
                if not up_path.is_file():
                    missing_ups.append(str(up_path))
                else:
                    up_insp = inspect_dataset_file(up_path)
                    source_fps[up_id] = up_insp.content_fingerprint
                    schema_fps[up_id] = up_insp.schema_fingerprint
        if missing_ups:
            checks.append(
                PreconditionCheck(
                    check_name="upstream_dependencies_available",
                    status=PreconditionStatus.FAILED,
                    message=f"Required upstream Silver datasets missing: {missing_ups}",
                )
            )
        else:
            checks.append(
                PreconditionCheck(
                    check_name="upstream_dependencies_available",
                    status=PreconditionStatus.PASSED,
                    message="Required upstream datasets exist on disk.",
                )
            )

    # Inspect target dataset outputs (bronze/silver/gold) for fingerprinting & read-only checks
    for ds_id, ds_path in pipe_paths.items():
        if ds_id.startswith("raw.") or not ds_path.is_file():
            continue
        insp = inspect_dataset_file(ds_path)
        source_fps[ds_id] = insp.content_fingerprint
        schema_fps[ds_id] = insp.schema_fingerprint

    if resolved_action in {RecoveryAction.REVALIDATE_DATASET, RecoveryAction.RECONCILE_OUTPUT}:
        ds_check_id = target_dataset_id
        if not ds_check_id:
            if pcfg.gold_file:
                ds_check_id = f"gold.{pcfg.dataset_name}"
            elif pcfg.silver_file:
                ds_check_id = f"silver.{pcfg.dataset_name}"
        ds_path_check = pipe_paths.get(ds_check_id or "")
        if ds_path_check is None or not ds_path_check.is_file():
            checks.append(
                PreconditionCheck(
                    check_name="required_datasets_exist",
                    status=PreconditionStatus.FAILED,
                    message=f"Target dataset '{ds_check_id}' missing on disk.",
                )
            )
        else:
            checks.append(
                PreconditionCheck(
                    check_name="required_datasets_exist",
                    status=PreconditionStatus.PASSED,
                    message=f"Target dataset '{ds_check_id}' verified on disk.",
                )
            )

    # 6. Restore version + physical artifact verification
    if resolved_action == RecoveryAction.RESTORE_PREVIOUS_VALID_VERSION:
        ds_restore_id = target_dataset_id or (
            f"gold.{pcfg.dataset_name}" if pcfg.gold_file else f"silver.{pcfg.dataset_name}"
        )
        ver_id = target_restore_version_id
        if not ver_id:
            latest_valid = lineage_repo.get_latest_valid_version(ds_restore_id)
            ver_id = str(latest_valid["dataset_version_id"]) if latest_valid else None
        if not ver_id:
            checks.append(
                PreconditionCheck(
                    check_name="restore_version_and_artifact_verified",
                    status=PreconditionStatus.FAILED,
                    message=(
                        f"No prior VALID version exists for '{ds_restore_id}' "
                        "(MANUAL_INTERVENTION_REQUIRED)."
                    ),
                )
            )
            unsupported_reason = unsupported_reason or "MANUAL_INTERVENTION_REQUIRED"
        else:
            art_path, ver_row, msg = resolve_restore_artifact(
                dataset_id=ds_restore_id,
                version_id=ver_id,
                config=config,
                lineage_repo=lineage_repo,
                recovery_repo=recovery_repo,
            )
            if art_path is None:
                checks.append(
                    PreconditionCheck(
                        check_name="restore_version_and_artifact_verified",
                        status=PreconditionStatus.FAILED,
                        message=f"{msg} (MANUAL_INTERVENTION_REQUIRED)",
                    )
                )
                unsupported_reason = unsupported_reason or "MANUAL_INTERVENTION_REQUIRED"
            else:
                source_fps[f"artifact:{ver_id}"] = (
                    ver_row.get("content_fingerprint") if ver_row else None
                )
                checks.append(
                    PreconditionCheck(
                        check_name="restore_version_and_artifact_verified",
                        status=PreconditionStatus.PASSED,
                        message=f"{msg} ({art_path.name})",
                        observed_value=ver_row.get("content_fingerprint") if ver_row else None,
                    )
                )

    # 8. Staleness verification against expected fingerprints (TOCTOU guard)
    if expected_source_fingerprints is not None:
        for k, exp_fp in expected_source_fingerprints.items():
            cur_fp = source_fps.get(k)
            if exp_fp != cur_fp:
                stale_reasons.append(f"Source fingerprint changed for '{k}': {exp_fp} -> {cur_fp}")
    if expected_schema_fingerprints is not None:
        for k, exp_sfp in expected_schema_fingerprints.items():
            cur_sfp = schema_fps.get(k)
            if exp_sfp != cur_sfp:
                stale_reasons.append(
                    f"Schema fingerprint changed for '{k}': {exp_sfp} -> {cur_sfp}"
                )
    if stale_reasons:
        checks.append(
            PreconditionCheck(
                check_name="fingerprints_unchanged_since_plan",
                status=PreconditionStatus.FAILED,
                message="; ".join(stale_reasons),
            )
        )
    elif expected_source_fingerprints is not None:
        checks.append(
            PreconditionCheck(
                check_name="fingerprints_unchanged_since_plan",
                status=PreconditionStatus.PASSED,
                message="All source and schema fingerprints match plan baseline.",
            )
        )

    # 14. Backup disk space available (min 20 MB free)
    usage = shutil.disk_usage(config.project_root)
    free_mb = round(usage.free / (1024 * 1024), 1)
    if free_mb < 20.0 and spec.requires_backup:
        checks.append(
            PreconditionCheck(
                check_name="backup_disk_space_available",
                status=PreconditionStatus.FAILED,
                message=f"Insufficient disk space ({free_mb} MB free; need >= 20 MB).",
            )
        )
    else:
        checks.append(
            PreconditionCheck(
                check_name="backup_disk_space_available",
                status=PreconditionStatus.PASSED,
                message=f"Adequate local storage free ({free_mb} MB).",
            )
        )

    # 15. Conflicting recovery lock
    active_lock = recovery_repo.get_active_lock()
    if active_lock is not None:
        checks.append(
            PreconditionCheck(
                check_name="no_conflicting_recovery_lock",
                status=PreconditionStatus.FAILED,
                message=(
                    f"Conflicting active recovery lock held by execution "
                    f"{active_lock['execution_id']} (plan {active_lock['plan_id']})."
                ),
            )
        )
    else:
        checks.append(
            PreconditionCheck(
                check_name="no_conflicting_recovery_lock",
                status=PreconditionStatus.PASSED,
                message="No active recovery execution lock.",
            )
        )

    if any(c.mandatory and c.status == PreconditionStatus.FAILED for c in checks):
        overall = PreconditionStatus.FAILED
    elif any(c.status == PreconditionStatus.NEEDS_MANUAL_REVIEW for c in checks):
        overall = PreconditionStatus.NEEDS_MANUAL_REVIEW
    else:
        overall = PreconditionStatus.PASSED

    return PreconditionReport(
        overall_status=overall,
        checks=checks,
        source_fingerprints=source_fps,
        schema_fingerprints=schema_fps,
        unsupported_reason=unsupported_reason,
        stale_reason="; ".join(stale_reasons) if stale_reasons else None,
        evaluated_at=_utc_now_iso(),
    )


def revalidate_plan_preconditions(
    config: TraceGuardConfig,
    plan: RecoveryPlan,
    *,
    ignore_lock_for_execution: bool = False,
) -> PreconditionReport:
    """Re-run precondition validation immediately before approval or execution (TOCTOU guard)."""
    report = validate_recovery_preconditions(
        config=config,
        incident_id=plan.incident_id,
        action=plan.recovery_action,
        pipeline_name=plan.affected_pipeline,
        target_dataset_id=plan.affected_datasets[0] if plan.affected_datasets else None,
        target_restore_version_id=plan.target_restore_version_id,
        replay_window_start=plan.replay_window_start,
        replay_window_end=plan.replay_window_end,
        expected_source_fingerprints=plan.source_fingerprints,
        expected_schema_fingerprints=plan.schema_fingerprints,
    )
    if ignore_lock_for_execution:
        filtered = [c for c in report.checks if c.check_name != "no_conflicting_recovery_lock"]
        overall = (
            PreconditionStatus.FAILED
            if any(c.mandatory and c.status == PreconditionStatus.FAILED for c in filtered)
            else (
                PreconditionStatus.NEEDS_MANUAL_REVIEW
                if any(c.status == PreconditionStatus.NEEDS_MANUAL_REVIEW for c in filtered)
                else PreconditionStatus.PASSED
            )
        )
        return report.model_copy(update={"checks": filtered, "overall_status": overall})
    return report
