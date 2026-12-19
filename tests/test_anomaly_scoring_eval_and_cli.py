"""Tests for evaluation, scoring, live incident integration, CLI, and dashboard."""

from __future__ import annotations

import pandas as pd
from streamlit.testing.v1 import AppTest
from typer.testing import CliRunner

from traceguard.anomaly_detection.evaluation import AnomalyEvaluationService
from traceguard.anomaly_detection.isolation_forest import IsolationForestEngine
from traceguard.anomaly_detection.scoring import AnomalyScoringService, assign_severity
from traceguard.anomaly_detection.telemetry_generator import generate_and_store_history
from traceguard.cli import app
from traceguard.config.loader import TraceGuardConfig
from traceguard.dashboard.data_service import load_dashboard_snapshot
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.metadata.ml_repository import AnomalyMetadataRepository
from traceguard.metadata.repository import MetadataRepository, PipelineRunRecord
from traceguard.pipelines.runner import run_all_pipelines

runner = CliRunner()


def test_severity_assignment_is_not_uniformly_critical() -> None:
    sev_cfg = TraceGuardConfig(
        project_root=".",  # type: ignore[arg-type]
        pipelines_config={"pipelines": {}},  # type: ignore[arg-type]
        quality_config={"datasets": {}},  # type: ignore[arg-type]
        storage=None,  # type: ignore[arg-type]
    ).anomaly_config.severity_thresholds

    assert assign_severity(0.01, 0.0, sev_cfg, is_anomaly=True) == "LOW"
    assert assign_severity(0.03, 0.0, sev_cfg, is_anomaly=True) == "MEDIUM"
    assert assign_severity(0.06, 0.0, sev_cfg, is_anomaly=True) == "HIGH"
    assert assign_severity(0.15, 0.0, sev_cfg, is_anomaly=True) == "CRITICAL"


def test_evaluation_comparison_and_single_class_edge_case(
    isolated_workspace: TraceGuardConfig,
) -> None:
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)
    generate_and_store_history(
        ml_repo,
        days=365,
        seed=42,
        train_ratio=0.60,
        calibration_ratio=0.20,
    )

    engine = IsolationForestEngine(
        isolated_workspace.anomaly_config,
        isolated_workspace.storage.models_dir,
    )
    for pname in isolated_workspace.pipelines_config.pipelines:
        rows = ml_repo.list_telemetry_observations(
            observation_kind="PIPELINE",
            pipeline_name=pname,
            source_type="SIMULATED",
            ascending=True,
        )
        engine.train_pipeline_model(pname, pd.DataFrame(rows), ml_repo)

    eval_service = AnomalyEvaluationService(isolated_workspace)
    evals = eval_service.evaluate_all()
    assert len(evals) >= 10
    detectors = {e.detector_name for e in evals}
    assert {
        "isolation_forest",
        "statistical_robust_z",
        "phase1_rule_baseline",
        "business_metrics_robust_z",
    }.issubset(detectors)
    for ev in evals:
        assert ev.dataset_type == "SIMULATED_HOLDOUT"
        assert 0.0 <= (ev.precision_score or 0.0) <= 1.0
        assert 0.0 <= (ev.recall_score or 0.0) <= 1.0
        assert len(ev.confusion_matrix) == 2


def test_live_anomaly_incident_creation_and_deduplication(
    isolated_workspace: TraceGuardConfig,
) -> None:
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)
    meta_repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    meta_repo.upsert_pipeline_definitions(isolated_workspace.pipelines_config.pipelines)

    # Even with a SIMULATED model trained, 1 LIVE run must return INSUFFICIENT_LIVE_BASELINE
    generate_and_store_history(
        ml_repo, days=365, seed=42, train_ratio=0.60, calibration_ratio=0.20
    )
    engine = IsolationForestEngine(
        isolated_workspace.anomaly_config,
        isolated_workspace.storage.models_dir,
    )
    for pname in isolated_workspace.pipelines_config.pipelines:
        rows = ml_repo.list_telemetry_observations(
            observation_kind="PIPELINE",
            pipeline_name=pname,
            source_type="SIMULATED",
            ascending=True,
        )
        engine.train_pipeline_model(
            pname, pd.DataFrame(rows), ml_repo, training_source_type="SIMULATED"
        )

    # Seed 35 normal LIVE pipeline runs in pipeline_runs, plus 1 anomalous LIVE run
    for day_idx in range(35):
        meta_repo.create_pipeline_run(
            PipelineRunRecord(
                run_id=f"run-live-norm-{day_idx:03d}",
                pipeline_name="orders_ingestion",
                execution_status="SUCCESS",
                start_timestamp=f"2026-11-{(day_idx % 28) + 1:02d}T{day_idx // 28:02d}:00:00+00:00",
                end_timestamp=f"2026-11-{(day_idx % 28) + 1:02d}T{day_idx // 28:02d}:00:01+00:00",
                execution_duration=0.38 + (day_idx % 5) * 0.01,
                records_read=30000 + (day_idx % 4) * 150,
                records_written=29980 + (day_idx % 4) * 150,
                number_of_invalid_records=20,
                duplicate_percentage=0.03,
                null_percentage=0.05,
            )
        )

    anom_run = PipelineRunRecord(
        run_id="run-live-anom-001",
        pipeline_name="orders_ingestion",
        execution_status="SUCCESS",
        start_timestamp="2026-12-11T12:00:00+00:00",
        end_timestamp="2026-12-11T12:00:18+00:00",
        execution_duration=18.0,
        records_read=8000,
        records_written=7900,
        number_of_invalid_records=100,
        duplicate_percentage=0.1,
        null_percentage=0.2,
    )
    meta_repo.create_pipeline_run(anom_run)

    scorer = AnomalyScoringService(isolated_workspace)
    first_scores = scorer.detect_and_persist(source="live", anomalies_only_return=True)
    assert any(
        s.pipeline_name == "orders_ingestion"
        and s.is_anomaly == 1
        and s.observation_id == "live-op-run-live-anom-001"
        for s in first_scores
    )

    incidents_after_first = meta_repo.list_incidents()
    assert len(incidents_after_first) >= 1
    assert any(inc["incident_type"].startswith("ML_") for inc in incidents_after_first)

    # Re-evaluating the same live observation & detector must NOT duplicate incidents
    scorer.detect_and_persist(source="live", anomalies_only_return=True)
    incidents_after_second = meta_repo.list_incidents()
    assert len(incidents_after_second) == len(incidents_after_first)


def test_ml_cli_workflow_and_dashboard_rendering(
    isolated_workspace: TraceGuardConfig,
    monkeypatch,
) -> None:
    root_arg = str(isolated_workspace.project_root)

    # Prepare Phase 1 small dataset & run so dashboard renders both Phase 1 + Phase 2 live data
    q_path = isolated_workspace.project_root / "config" / "quality_rules.yaml"
    q_text = q_path.read_text(encoding="utf-8")
    q_text = (
        q_text.replace("warning_min: 4500", "warning_min: 40")
        .replace("fail_min: 4000", "fail_min: 30")
        .replace("warning_min: 25000", "warning_min: 180")
        .replace("fail_min: 20000", "fail_min: 150")
        .replace("warning_min: 20", "warning_min: 1")
    )
    q_path.write_text(q_text, encoding="utf-8")

    generate_demo_data(
        isolated_workspace.storage.raw_dir,
        seed=42,
        days=10,
        num_customers=50,
        num_orders=200,
    )
    run_all_pipelines(project_root=isolated_workspace.project_root)

    res_gen = runner.invoke(
        app, ["ml", "generate-history", "--days", "365", "--seed", "42", "--project-root", root_arg]
    )
    assert res_gen.exit_code == 0, res_gen.output

    res_hist = runner.invoke(app, ["ml", "history", "--limit", "5", "--project-root", root_arg])
    assert res_hist.exit_code == 0, res_hist.output

    res_train = runner.invoke(app, ["ml", "train", "--project-root", root_arg])
    assert res_train.exit_code == 0, res_train.output
    assert "TRAINED" in res_train.output

    res_models = runner.invoke(app, ["ml", "models", "--project-root", root_arg])
    assert res_models.exit_code == 0, res_models.output
    assert "isolation_forest" in res_models.output

    res_eval = runner.invoke(app, ["ml", "evaluate", "--project-root", root_arg])
    assert res_eval.exit_code == 0, res_eval.output
    assert "phase1_rule_baseline" in res_eval.output

    res_det_sim = runner.invoke(
        app, ["ml", "detect", "--source", "simulated", "--project-root", root_arg]
    )
    assert res_det_sim.exit_code == 0, res_det_sim.output

    res_det_live = runner.invoke(
        app, ["ml", "detect", "--source", "live", "--project-root", root_arg]
    )
    assert res_det_live.exit_code == 0, res_det_live.output

    res_results = runner.invoke(app, ["ml", "results", "--project-root", root_arg])
    assert res_results.exit_code == 0, res_results.output

    res_report = runner.invoke(app, ["ml", "report", "--project-root", root_arg])
    assert res_report.exit_code == 0, res_report.output
    assert "Evaluation Report" in res_report.output

    snapshot = load_dashboard_snapshot(isolated_workspace.project_root)
    assert snapshot.ml_summary["trained_models_count"] == 3
    assert snapshot.ml_summary["total_anomalies"] > 0
    assert not snapshot.ml_evaluations.empty

    # Verify Streamlit dashboard renders both Phase 1 and Phase 2 sections without exceptions
    monkeypatch.chdir(isolated_workspace.project_root)
    from traceguard.dashboard import app as dashboard_module

    at = AppTest.from_file(dashboard_module.__file__).run(timeout=30)
    assert not at.exception, f"Dashboard raised exception: {at.exception}"
    headers = [h.value for h in at.header]
    assert "A. Overview" in headers
    assert "F. Machine Learning Intelligence" in headers
