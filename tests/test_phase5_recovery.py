"""Comprehensive Phase 5 recovery, approval, replay, restore, reconcile, & Chaos Lab tests."""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest
from typer.testing import CliRunner

from traceguard.chaos_lab.recovery_scenarios import execute_chaos_fault_recovery_scenario
from traceguard.cli import app
from traceguard.config.loader import TraceGuardConfig
from traceguard.dashboard.data_service import load_dashboard_snapshot
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.lineage.registry import compute_file_fingerprint
from traceguard.metadata.ai_repository import AIMetadataRepository
from traceguard.metadata.database import initialize_database
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.repository import IncidentRecord, MetadataRepository, PipelineRunRecord
from traceguard.pipelines.runner import run_all_pipelines
from traceguard.recovery.approval import ApprovalError
from traceguard.recovery.audit import RecoveryLockConflictError
from traceguard.recovery.executor import RecoveryExecutionError
from traceguard.recovery.models import (
    ApprovalStatus,
    ExecutionStatus,
    IncidentRecoveryState,
    PlanStatus,
    PreconditionStatus,
    ReconciliationStatus,
    RecoveryAction,
)
from traceguard.recovery.planner import verify_plan_integrity
from traceguard.recovery.registry import RecoveryNotSupportedError, ensure_approved_storage_path
from traceguard.recovery.service import RecoveryService
from traceguard.storage.parquet_io import read_parquet, write_parquet

runner = CliRunner()


def _prep_workspace(cfg: TraceGuardConfig, *, inject_fault: str | None = "duplicate_burst") -> str:
    cfg.quality_config.datasets["customers"].record_count.warning_min = 40
    cfg.quality_config.datasets["customers"].record_count.fail_min = 30
    cfg.quality_config.datasets["orders"].record_count.warning_min = 180
    cfg.quality_config.datasets["orders"].record_count.fail_min = 150
    cfg.quality_config.datasets["daily_revenue"].record_count.warning_min = 1
    cfg.quality_config.datasets["daily_revenue"].record_count.fail_min = 1

    generate_demo_data(cfg.storage.raw_dir, seed=42, days=7, num_customers=50, num_orders=200)
    run_all_pipelines(config=cfg)
    if inject_fault:
        run_all_pipelines(config=cfg, fault=inject_fault, fault_target="orders_ingestion")
    incs = MetadataRepository(cfg.storage.metadata_db).list_incidents(limit=20)
    if incs:
        return str(incs[0]["incident_id"])
    return ""


def test_action_allowlist_path_guard_plan_hashing_and_tamper_detection(
    isolated_workspace: TraceGuardConfig,
) -> None:
    inc_id = _prep_workspace(isolated_workspace)
    svc = RecoveryService(isolated_workspace)

    assert len(svc.supported_actions()) == 6
    with pytest.raises(RecoveryNotSupportedError, match="Unsupported recovery action"):
        svc.create_plan(incident_id=inc_id, action="DROP_TABLE_ARBITRARY_SQL")

    with pytest.raises(PermissionError, match="outside approved"):
        ensure_approved_storage_path(Path("C:/Windows/System32/cmd.exe"), isolated_workspace)

    plan = svc.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
        operator_label="alice",
    )
    assert plan.plan_status == PlanStatus.DRAFT
    assert plan.preconditions.overall_status == PreconditionStatus.PASSED
    assert verify_plan_integrity(plan) is True

    # Modifying any critical property breaks hash verification and invalidates approval
    tampered = plan.model_copy(update={"affected_pipeline": "customers_ingestion"})
    assert verify_plan_integrity(tampered) is False


def test_dry_run_never_mutates_data_and_stale_fingerprints_are_blocked(
    isolated_workspace: TraceGuardConfig,
) -> None:
    inc_id = _prep_workspace(isolated_workspace)
    svc = RecoveryService(isolated_workspace)

    tracked = [
        isolated_workspace.storage.raw_dir / "orders.csv",
        isolated_workspace.storage.bronze_dir / "orders.parquet",
        isolated_workspace.storage.silver_dir / "orders.parquet",
        isolated_workspace.storage.gold_dir / "daily_revenue.parquet",
    ]
    before_fps = {str(p): compute_file_fingerprint(p) for p in tracked}

    plan = svc.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
    )
    dry = svc.run_dry_run(plan.plan_id, operator_label="tester")
    assert dry.mode == "DRY_RUN_ONLY"
    assert not dry.failed_preconditions
    assert {str(p): compute_file_fingerprint(p) for p in tracked} == before_fps

    # Mutate raw file slightly to simulate unexpected drift AFTER planning (TOCTOU guard)
    orders_csv = isolated_workspace.storage.raw_dir / "orders.csv"
    orders_csv.write_text(orders_csv.read_text(encoding="utf-8") + "\n", encoding="utf-8")
    with pytest.raises(ApprovalError, match="STALE"):
        svc.approve_plan(
            plan.plan_id,
            operator_label="tester",
            approval_phrase=f"APPROVE PLAN {plan.plan_id}",
        )
    updated_plan = svc.repo.get_plan(plan.plan_id)
    assert updated_plan is not None and updated_plan.plan_status == PlanStatus.STALE


def test_approval_rules_expiration_single_use_and_execution_idempotency(
    isolated_workspace: TraceGuardConfig,
) -> None:
    inc_id = _prep_workspace(isolated_workspace)
    svc = RecoveryService(isolated_workspace)

    plan = svc.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
    )

    # Execute without approval rejected
    with pytest.raises(ApprovalError, match="no recorded approval"):
        svc.execute_plan(plan.plan_id)

    # Wrong approval phrase rejected
    with pytest.raises(ApprovalError, match="Invalid approval phrase"):
        svc.approve_plan(plan.plan_id, operator_label="bob", approval_phrase="YES RUN IT")

    # Expired plan rejected
    expired_plan = svc.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
        ttl_minutes=-5,
    )
    with pytest.raises(ApprovalError, match="expired"):
        svc.approve_plan(
            expired_plan.plan_id,
            operator_label="bob",
            approval_phrase=f"APPROVE PLAN {expired_plan.plan_id}",
        )

    # Valid approval & execution succeeds once, updates incident to RECOVERED & keeps description
    orig_desc = next(
        i["description"]
        for i in svc.planner.meta_repo.list_incidents(limit=10)
        if i["incident_id"] == inc_id
    )
    appr = svc.approve_plan(
        plan.plan_id,
        operator_label="bob",
        approval_phrase=f"APPROVE PLAN {plan.plan_id}",
    )
    assert appr.identity_authenticated is False
    ex = svc.execute_plan(plan.plan_id, operator_label="bob")
    assert ex.execution_status == ExecutionStatus.COMPLETED
    assert ex.reconciliation_status == ReconciliationStatus.VALIDATED
    assert len(ex.backup_locations) >= 1
    assert all(Path(b).is_file() for b in ex.backup_locations)

    # Approval consumed -> second execution blocked cleanly
    with pytest.raises(ApprovalError, match="single-use"):
        svc.execute_plan(plan.plan_id)

    # Duplicate idempotency check also verified on repo
    re_appr = svc.repo.get_latest_approval(plan.plan_id)
    assert re_appr is not None and re_appr.approval_status == ApprovalStatus.CONSUMED
    svc.repo.update_approval_status(re_appr.approval_id, ApprovalStatus.APPROVED)
    with pytest.raises(RecoveryExecutionError, match="Duplicate execution blocked"):
        svc.execute_plan(plan.plan_id)

    after_inc = next(
        i for i in svc.planner.meta_repo.list_incidents(limit=10) if i["incident_id"] == inc_id
    )
    assert after_inc["recovery_state"] == IncidentRecoveryState.RECOVERED.value
    assert after_inc["incident_status"] == "RESOLVED"
    assert after_inc["description"] == orig_desc


def test_staging_failure_promotion_rollback_and_restore_versions(
    isolated_workspace: TraceGuardConfig,
) -> None:
    _prep_workspace(isolated_workspace, inject_fault=None)
    svc = RecoveryService(isolated_workspace)
    lineage_repo = LineageMetadataRepository(isolated_workspace.storage.metadata_db)

    silver_orders = isolated_workspace.storage.silver_dir / "orders.parquet"
    gold_path = isolated_workspace.storage.gold_dir / "daily_revenue.parquet"
    v_silver = lineage_repo.get_latest_valid_version("silver.orders")
    v_gold = lineage_repo.get_latest_valid_version("gold.daily_revenue")
    assert v_silver is not None and v_gold is not None

    # Archive clean Silver snapshot, then test restore & rollback paths
    svc.executor.backup_mgr.archive_valid_version_snapshot(
        execution_id=None,
        dataset_id="silver.orders",
        version_id=str(v_silver["dataset_version_id"]),
        file_path=silver_orders,
    )

    # Create synthetic corruption incident on Silver orders (missing/bad row)
    bad_df = read_parquet(silver_orders).iloc[:2].copy()
    write_parquet(bad_df, silver_orders)
    MetadataRepository(isolated_workspace.storage.metadata_db).create_pipeline_run(
        PipelineRunRecord(
            run_id="run-corrupt-s",
            pipeline_name="orders_ingestion",
            execution_status="FAILED",
            start_timestamp="2026-12-12T00:00:00Z",
        )
    )
    MetadataRepository(isolated_workspace.storage.metadata_db).create_incident(
        IncidentRecord(
            incident_id="inc-restore-1",
            pipeline_name="orders_ingestion",
            run_id="run-corrupt-s",
            incident_type="DATA_CORRUPTION",
            severity="CRITICAL",
            description="Corrupt Silver orders",
            observed_at="2026-12-12T00:00:01Z",
            incident_status="OPEN",
        )
    )

    # Test promotion failure rollback: active corrupted file MUST stay preserved via backup
    rest_plan = svc.create_restore_plan(
        incident_id="inc-restore-1",
        dataset_id="silver.orders",
        version_id=str(v_silver["dataset_version_id"]),
    )
    svc.approve_plan(
        rest_plan.plan_id,
        operator_label="op",
        approval_phrase=f"APPROVE PLAN {rest_plan.plan_id}",
    )
    fp_before_fail = compute_file_fingerprint(silver_orders)
    with patch.object(
        svc.executor.backup_mgr,
        "promote_staged_files",
        side_effect=OSError("Simulated disk error midway through promotion"),
    ):
        ex_rb = svc.execute_plan(rest_plan.plan_id)
    assert ex_rb.execution_status == ExecutionStatus.ROLLED_BACK
    assert compute_file_fingerprint(silver_orders) == fp_before_fail

    # Now execute valid restore cleanly and verify original row count returns
    rest_plan2 = svc.create_restore_plan(
        incident_id="inc-restore-1",
        dataset_id="silver.orders",
        version_id=str(v_silver["dataset_version_id"]),
    )
    svc.approve_plan(
        rest_plan2.plan_id,
        operator_label="op",
        approval_phrase=f"APPROVE PLAN {rest_plan2.plan_id}",
    )
    ex_ok = svc.execute_plan(rest_plan2.plan_id)
    assert ex_ok.execution_status == ExecutionStatus.COMPLETED
    assert len(read_parquet(silver_orders)) == 200

    # Test unverifiable physical backup -> blocked (MANUAL_INTERVENTION_REQUIRED)
    corrupt_ver = str(v_gold["dataset_version_id"])
    write_parquet(read_parquet(gold_path).iloc[:0], gold_path)
    blocked_restore_plan = svc.create_restore_plan(
        incident_id="inc-restore-1",
        dataset_id="gold.daily_revenue",
        version_id=corrupt_ver,
    )
    assert blocked_restore_plan.plan_status == PlanStatus.MANUAL_INTERVENTION_REQUIRED


def test_window_replay_supported_vs_unsupported_and_manual_intervention_cases(
    isolated_workspace: TraceGuardConfig,
) -> None:
    inc_id = _prep_workspace(isolated_workspace)
    svc = RecoveryService(isolated_workspace)

    # 1. Partial window replay on customers_ingestion -> RECOVERY_NOT_SUPPORTED
    cust_win_plan = svc.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="customers_ingestion",
        replay_window_start="2026-12-01T00:00:00Z",
        replay_window_end="2026-12-05T00:00:00Z",
    )
    assert cust_win_plan.plan_status == PlanStatus.RECOVERY_NOT_SUPPORTED

    # 2. Partial window replay on orders_ingestion -> supported + PARTIAL reconciliation
    df_orders = pd.read_csv(isolated_workspace.storage.raw_dir / "orders.csv")
    ts_min = pd.to_datetime(df_orders["order_timestamp"], utc=True).min()
    win_end = (ts_min + timedelta(days=3)).isoformat()
    ord_win_plan = svc.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
        replay_window_start=ts_min.isoformat(),
        replay_window_end=win_end,
    )
    assert ord_win_plan.plan_status == PlanStatus.DRAFT
    svc.approve_plan(
        ord_win_plan.plan_id,
        operator_label="op",
        approval_phrase=f"APPROVE PLAN {ord_win_plan.plan_id}",
    )
    ex_win = svc.execute_plan(ord_win_plan.plan_id)
    assert ex_win.execution_status == ExecutionStatus.COMPLETED
    assert ex_win.reconciliation_status == ReconciliationStatus.PARTIAL

    # 3. Missing raw CSV -> MANUAL_INTERVENTION_REQUIRED
    raw_orders = isolated_workspace.storage.raw_dir / "orders.csv"
    saved_csv = raw_orders.read_text(encoding="utf-8")
    raw_orders.unlink()
    missing_plan = svc.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
    )
    assert missing_plan.plan_status == PlanStatus.MANUAL_INTERVENTION_REQUIRED

    # 4. Unknown raw schema drift -> MANUAL_INTERVENTION_REQUIRED
    raw_orders.write_text(saved_csv, encoding="utf-8")
    drifted = pd.read_csv(raw_orders)
    drifted["mystery_unknown_col"] = "drift"
    drifted.to_csv(raw_orders, index=False)
    drift_plan = svc.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
    )
    assert drift_plan.plan_status == PlanStatus.MANUAL_INTERVENTION_REQUIRED

    # Restore clean CSV for any further checks & verify simulated provenance rejection
    raw_orders.write_text(saved_csv, encoding="utf-8")
    meta = MetadataRepository(isolated_workspace.storage.metadata_db)
    meta.create_pipeline_run(
        PipelineRunRecord(
            run_id="run-sim-bad",
            pipeline_name="orders_ingestion",
            execution_status="FAILED",
            start_timestamp="2026-12-12T01:00:00Z",
        )
    )
    meta.create_incident(
        IncidentRecord(
            incident_id="inc-sim-only",
            pipeline_name="orders_ingestion",
            run_id="run-sim-bad",
            incident_type="SIMULATED_ANOMALY",
            severity="MEDIUM",
            description="Simulated event",
            observed_at="2026-12-12T01:00:01Z",
            incident_status="OPEN",
            evidence={"execution_provenance": "SIMULATED_TELEMETRY"},
        )
    )
    sim_plan = svc.create_plan(
        incident_id="inc-sim-only",
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
    )
    assert sim_plan.plan_status == PlanStatus.RECOVERY_NOT_SUPPORTED


def test_concurrency_locks_ai_advisory_readonly_cli_dashboard_and_migration(
    isolated_workspace: TraceGuardConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    inc_id = _prep_workspace(isolated_workspace)
    svc = RecoveryService(isolated_workspace)

    # Seed saved Phase 4 AI recommendation and verify planner reads it as advisory ONLY
    AIMetadataRepository(isolated_workspace.storage.metadata_db).save_investigation(
        investigation_id="inv-adv-1",
        incident_id=inc_id,
        user_question="What should we do?",
        model_name="qwen3:4b",
        embedding_model_name="nomic-embed-text",
        investigation_status="COMPLETED",
        created_timestamp="2026-12-12T02:00:00Z",
        execution_duration=1.0,
        source_provenance="SYNTHETIC_DEMO",
        error_message=None,
        retrieved_hits=[],
        response_id="resp-adv-1",
        structured_response_json=json.dumps(
            {
                "incident_id": inc_id,
                "investigation_summary": "Duplicate burst detected; consider REPLAY_FROM_RAW.",
                "recommended_checks": [
                    {
                        "action": "Validate raw source before REPLAY_FROM_RAW.",
                        "rationale": "Read-only check",
                        "evidence_ids": [],
                    }
                ],
            }
        ),
    )
    adv = svc.get_ai_advisory(inc_id)
    assert adv is not None and adv.proposed_action == RecoveryAction.REPLAY_FROM_RAW

    # Lock lease conflict & automatic expired-lease reaping
    svc.repo.acquire_lock(execution_id="exec-other", plan_id="p-other", ttl_seconds=120)
    with pytest.raises(RecoveryLockConflictError):
        svc.repo.acquire_lock(execution_id="exec-two", plan_id="p-two", ttl_seconds=120)
    with sqlite3.connect(isolated_workspace.storage.metadata_db) as conn:
        past = (datetime.now(UTC) - timedelta(seconds=10)).isoformat()
        conn.execute("UPDATE recovery_locks SET expires_at = ?", (past,))
    svc.repo.acquire_lock(execution_id="exec-after-expire", plan_id="p-new", ttl_seconds=120)
    svc.repo.release_lock(execution_id="exec-after-expire")

    # CLI workflow end-to-end (without Ollama running)
    root_arg = str(isolated_workspace.project_root)
    assert runner.invoke(app, ["recovery", "actions", "--project-root", root_arg]).exit_code == 0

    r_plan = runner.invoke(
        app,
        [
            "recovery",
            "plan",
            "--incident",
            inc_id,
            "--action",
            "REPLAY_FROM_RAW",
            "--project-root",
            root_arg,
        ],
    )
    assert r_plan.exit_code == 0, r_plan.output
    plan_id = svc.repo.list_plans(incident_id=inc_id, limit=5)[0]["plan_id"]

    assert (
        runner.invoke(
            app, ["recovery", "dry-run", "--plan", plan_id, "--project-root", root_arg]
        ).exit_code
        == 0
    )
    assert (
        runner.invoke(
            app, ["recovery", "validate", "--plan", plan_id, "--project-root", root_arg]
        ).exit_code
        == 0
    )
    assert (
        runner.invoke(
            app,
            [
                "recovery",
                "approve",
                "--plan",
                plan_id,
                "--operator",
                "cli_op",
                "--phrase",
                f"APPROVE PLAN {plan_id}",
                "--project-root",
                root_arg,
            ],
        ).exit_code
        == 0
    )
    r_exec = runner.invoke(
        app, ["recovery", "execute", "--plan", plan_id, "--project-root", root_arg]
    )
    assert r_exec.exit_code == 0, r_exec.output
    exec_id = svc.repo.list_executions(incident_id=inc_id, limit=5)[0]["execution_id"]
    assert (
        runner.invoke(
            app, ["recovery", "status", "--execution", exec_id, "--project-root", root_arg]
        ).exit_code
        == 0
    )
    assert (
        runner.invoke(
            app, ["recovery", "history", "--incident", inc_id, "--project-root", root_arg]
        ).exit_code
        == 0
    )
    assert (
        runner.invoke(
            app,
            ["recovery", "versions", "--dataset", "silver.orders", "--project-root", root_arg],
        ).exit_code
        == 0
    )

    # Dashboard Section I render check with Ollama offline
    monkeypatch.chdir(isolated_workspace.project_root)
    snap = load_dashboard_snapshot(isolated_workspace.project_root)
    assert snap.recovery_overview["successful_recoveries"] >= 1
    repo_root = Path(__file__).resolve().parent.parent
    app_path = repo_root / "src" / "traceguard" / "dashboard" / "app.py"
    with patch(
        "traceguard.dashboard.data_service.OllamaClient.list_models",
        side_effect=RuntimeError("offline"),
    ):
        at = AppTest.from_file(str(app_path)).run(timeout=45)
        assert not at.exception

    # Safe Phase 1->5 migration check preserves legacy incidents cleanly
    legacy_db = isolated_workspace.project_root / "legacy_p4.db"
    with sqlite3.connect(legacy_db) as conn:
        conn.executescript(
            """
            CREATE TABLE pipeline_definitions (
                pipeline_name TEXT PRIMARY KEY, dataset_name TEXT NOT NULL,
                description TEXT NOT NULL, depends_on_json TEXT NOT NULL,
                config_json TEXT NOT NULL, updated_at TEXT NOT NULL
            );
            CREATE TABLE pipeline_runs (
                run_id TEXT PRIMARY KEY, pipeline_name TEXT NOT NULL,
                execution_status TEXT NOT NULL, start_timestamp TEXT NOT NULL
            );
            CREATE TABLE quality_results (
                check_id INTEGER PRIMARY KEY, run_id TEXT NOT NULL,
                check_name TEXT NOT NULL, dataset_name TEXT NOT NULL,
                check_status TEXT NOT NULL, observed_value TEXT NOT NULL,
                expected_value TEXT NOT NULL, failure_message TEXT, executed_at TEXT NOT NULL
            );
            CREATE TABLE incidents (
                incident_id TEXT PRIMARY KEY, pipeline_name TEXT NOT NULL, run_id TEXT NOT NULL,
                incident_type TEXT NOT NULL, severity TEXT NOT NULL, description TEXT NOT NULL,
                observed_at TEXT NOT NULL, incident_status TEXT NOT NULL, evidence_json TEXT
            );
            INSERT INTO incidents VALUES (
                'inc-p1', 'orders_ingestion', 'r1', 'NULL_SPIKE', 'HIGH', 'legacy desc',
                '2026-12-01T00:00:00Z', 'OPEN', '{}'
            );
            """
        )
    initialize_database(legacy_db)
    with sqlite3.connect(legacy_db) as conn:
        row = conn.execute("SELECT recovery_state, description FROM incidents").fetchone()
        assert row == ("OPEN", "legacy desc")


@pytest.mark.parametrize(
    "scenario_name",
    [
        "duplicate_burst",
        "null_spike",
        "schema_drift",
        "volume_drop",
        "upstream_dependency_failure",
        "failed_downstream_pipeline",
        "dataset_output_corruption",
    ],
)
def test_chaos_lab_all_seven_recovery_scenarios(
    isolated_workspace: TraceGuardConfig,
    scenario_name: str,
) -> None:
    isolated_workspace.quality_config.datasets["customers"].record_count.warning_min = 40
    isolated_workspace.quality_config.datasets["customers"].record_count.fail_min = 30
    isolated_workspace.quality_config.datasets["orders"].record_count.warning_min = 180
    isolated_workspace.quality_config.datasets["orders"].record_count.fail_min = 150
    isolated_workspace.quality_config.datasets["daily_revenue"].record_count.warning_min = 1
    isolated_workspace.quality_config.datasets["daily_revenue"].record_count.fail_min = 1
    generate_demo_data(
        isolated_workspace.storage.raw_dir, seed=42, days=7, num_customers=50, num_orders=200
    )

    outcome = execute_chaos_fault_recovery_scenario(isolated_workspace, scenario=scenario_name)
    assert outcome.dry_run_mode == "DRY_RUN_ONLY"
    assert outcome.recovered is True
    assert outcome.execution_status == ExecutionStatus.COMPLETED.value
    assert outcome.reconciliation_status in {
        ReconciliationStatus.VALIDATED.value,
        ReconciliationStatus.PARTIAL.value,
    }
    assert outcome.final_incident_recovery_state == IncidentRecoveryState.RECOVERED.value
