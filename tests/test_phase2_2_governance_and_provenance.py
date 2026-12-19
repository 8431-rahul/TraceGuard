"""Phase 2.2 tests for detection governance, calibration reporting, and provenance."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from traceguard.anomaly_detection.business_metrics import extract_live_business_observations
from traceguard.anomaly_detection.evaluation import AnomalyEvaluationService
from traceguard.anomaly_detection.isolation_forest import IsolationForestEngine
from traceguard.anomaly_detection.scoring import AnomalyScoringService
from traceguard.anomaly_detection.telemetry_generator import (
    build_live_pipeline_observation,
    generate_and_store_history,
)
from traceguard.config.loader import TraceGuardConfig
from traceguard.config.models import (
    BusinessDataProvenance,
    DetectorOperationalStatus,
    ExecutionProvenance,
    ProvenanceConfig,
)
from traceguard.dashboard.data_service import load_dashboard_snapshot
from traceguard.metadata.database import initialize_database
from traceguard.metadata.ml_repository import AnomalyMetadataRepository
from traceguard.metadata.repository import (
    IncidentRecord,
    MetadataRepository,
    PipelineRunRecord,
)
from traceguard.storage.parquet_io import write_parquet


def _seed_live_pipeline_runs(
    meta_repo: MetadataRepository,
    pipeline_name: str,
    count: int,
    *,
    anomaly_last: bool = False,
) -> None:
    for idx in range(count):
        is_anom = anomaly_last and idx == count - 1
        ts = (pd.Timestamp("2026-10-01T08:00:00Z") + pd.Timedelta(days=idx)).isoformat()
        records_read = 50 if is_anom else 5000 + (idx % 5) * 40
        duration = 14.5 if is_anom else 0.35 + (idx % 4) * 0.02
        meta_repo.create_pipeline_run(
            PipelineRunRecord(
                run_id=f"live-{pipeline_name}-{idx:03d}",
                pipeline_name=pipeline_name,
                execution_status="WARNING" if is_anom else "SUCCESS",
                start_timestamp=ts,
                end_timestamp=ts,
                execution_duration=duration,
                records_read=records_read,
                records_written=records_read,
                number_of_invalid_records=50 if is_anom else 0,
                duplicate_percentage=35.0 if is_anom else 0.0,
                null_percentage=40.0 if is_anom else 0.0,
                schema_fingerprint="fp-v1",
            )
        )


def test_advisory_only_scores_without_creating_incidents(
    isolated_workspace: TraceGuardConfig,
) -> None:
    meta_repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    meta_repo.upsert_pipeline_definitions(isolated_workspace.pipelines_config.pipelines)
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)

    # Set statistical_robust_z AND isolation_forest to ADVISORY_ONLY on customers_ingestion
    isolated_workspace.anomaly_config.governance.policies["customers_ingestion"] = {
        "isolation_forest": DetectorOperationalStatus.ADVISORY_ONLY,
        "statistical_robust_z": DetectorOperationalStatus.ADVISORY_ONLY,
    }

    # 35 normal baseline runs + 1 anomalous run on day 36
    _seed_live_pipeline_runs(meta_repo, "customers_ingestion", 36, anomaly_last=True)

    # Sync live obs and verify statistical_robust_z detects anomaly in ADVISORY_ONLY mode
    scorer = AnomalyScoringService(isolated_workspace)
    batch = scorer.detect_with_status(source="live")

    stat_anoms = [
        a
        for a in batch.anomalies
        if a.pipeline_name == "customers_ingestion"
        and a.detector_name == "statistical_robust_z"
    ]
    assert len(stat_anoms) >= 1
    assert all(a.detector_operational_status == "ADVISORY_ONLY" for a in stat_anoms)
    assert all(a.incident_id is None for a in stat_anoms)
    # Advisory detections must never create incidents
    assert meta_repo.list_incidents() == []

    # Verify stored DB rows preserve ADVISORY_ONLY status and NULL incident_id
    stored = ml_repo.list_anomaly_scores(anomalies_only=True)
    assert len(stored) >= 1
    assert all(row["detector_operational_status"] == "ADVISORY_ONLY" for row in stored)
    assert all(row["incident_id"] is None for row in stored)


def test_disabled_detector_never_scores_or_persists_records(
    isolated_workspace: TraceGuardConfig,
) -> None:
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)
    generate_and_store_history(
        ml_repo, days=365, seed=42, train_ratio=0.60, calibration_ratio=0.20
    )

    isolated_workspace.anomaly_config.governance.policies["customers_ingestion"] = {
        "isolation_forest": DetectorOperationalStatus.DISABLED,
        "statistical_robust_z": DetectorOperationalStatus.DISABLED,
    }

    scorer = AnomalyScoringService(isolated_workspace)
    batch = scorer.detect_with_status(source="simulated")
    cust_anoms = [a for a in batch.anomalies if a.pipeline_name == "customers_ingestion"]
    assert cust_anoms == []
    cust_scores = [
        r
        for r in ml_repo.list_anomaly_scores(anomalies_only=False, limit=1000)
        if r.get("pipeline_name") == "customers_ingestion"
    ]
    assert cust_scores == []


def test_active_detector_creates_deduplicated_live_incidents_and_preserves_existing(
    isolated_workspace: TraceGuardConfig,
) -> None:
    meta_repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    meta_repo.upsert_pipeline_definitions(isolated_workspace.pipelines_config.pipelines)
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)

    # Pre-existing Phase 1 incident must remain untouched
    meta_repo.create_pipeline_run(
        PipelineRunRecord(
            run_id="phase1-prior-run",
            pipeline_name="orders_ingestion",
            execution_status="FAILED",
            start_timestamp="2026-09-01T00:00:00Z",
            end_timestamp="2026-09-01T00:00:01Z",
            execution_duration=1.0,
            records_read=100,
            records_written=0,
        )
    )
    meta_repo.create_incident(
        IncidentRecord(
            incident_id="INC-PHASE1-KEEP",
            pipeline_name="orders_ingestion",
            run_id="phase1-prior-run",
            incident_type="QUALITY_FAILURE",
            severity="HIGH",
            description="Existing Phase 1 incident",
            observed_at="2026-09-01T00:00:01Z",
            incident_status="OPEN",
        )
    )

    # 35 normal + 1 anomalous LIVE run on orders_ingestion (ACTIVE statistical detector)
    _seed_live_pipeline_runs(meta_repo, "orders_ingestion", 36, anomaly_last=True)

    scorer = AnomalyScoringService(isolated_workspace)
    first_batch = scorer.detect_with_status(source="live")
    active_anoms = [
        a
        for a in first_batch.anomalies
        if a.pipeline_name == "orders_ingestion" and a.incident_id is not None
    ]
    assert len(active_anoms) >= 1
    assert all(a.detector_operational_status == "ACTIVE" for a in active_anoms)
    assert all(a.execution_provenance == "OBSERVED_LOCAL_EXECUTION" for a in active_anoms)
    assert all(a.business_data_provenance == "SYNTHETIC_DEMO" for a in active_anoms)

    incidents_after_first = meta_repo.list_incidents()
    incident_ids = {str(i["incident_id"]) for i in incidents_after_first}
    assert "INC-PHASE1-KEEP" in incident_ids
    for a in active_anoms:
        assert str(a.incident_id) in incident_ids
        assert str(a.incident_id) != "INC-PHASE1-KEEP"

    # Re-scoring same live observations must not create duplicate ML incidents
    scorer.detect_with_status(source="live")
    incidents_after_second = meta_repo.list_incidents()
    assert len(incidents_after_second) == len(incidents_after_first)
    assert ml_repo.list_anomaly_scores(anomalies_only=True)


def test_calibration_status_and_fpr_computation(
    isolated_workspace: TraceGuardConfig,
) -> None:
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)
    generate_and_store_history(
        ml_repo, days=365, seed=42, train_ratio=0.60, calibration_ratio=0.20
    )

    engine = IsolationForestEngine(
        isolated_workspace.anomaly_config,
        isolated_workspace.storage.models_dir,
    )
    rows = ml_repo.list_telemetry_observations(
        observation_kind="PIPELINE",
        pipeline_name="orders_ingestion",
        source_type="SIMULATED",
        ascending=True,
    )
    outcome = engine.train_pipeline_model("orders_ingestion", pd.DataFrame(rows), ml_repo)
    assert outcome.status == "TRAINED"
    assert outcome.model_record.observed_calibration_fpr is not None
    assert 0.0 <= outcome.model_record.observed_calibration_fpr <= 1.0
    assert outcome.model_record.calibration_status in {
        "CALIBRATED",
        "FPR_EXCEEDS_TARGET",
    }

    # Evaluate all detectors and verify calibration status & target vs observed FPR fields
    for pname in isolated_workspace.pipelines_config.pipelines:
        p_rows = ml_repo.list_telemetry_observations(
            observation_kind="PIPELINE",
            pipeline_name=pname,
            source_type="SIMULATED",
            ascending=True,
        )
        engine.train_pipeline_model(pname, pd.DataFrame(p_rows), ml_repo)

    eval_svc = AnomalyEvaluationService(isolated_workspace)
    evals = eval_svc.evaluate_all()
    assert len(evals) > 0
    for ev in evals:
        assert ev.target_false_positive_rate == pytest.approx(0.05)
        expected_statuses = (
            {"RULE_BASELINE"}
            if ev.detector_name == "phase1_rule_baseline"
            else {"CALIBRATED", "FPR_EXCEEDS_TARGET", "INSUFFICIENT_CALIBRATION"}
        )
        assert ev.calibration_status in expected_statuses
        assert ev.execution_provenance == "SIMULATED_TELEMETRY"
        assert ev.business_data_provenance == "SYNTHETIC_DEMO"

    # Tight target FPR (0.0) triggers FPR_EXCEEDS_TARGET when any calibration point is flagged
    isolated_workspace.anomaly_config.governance.target_false_positive_rate = 0.0
    if outcome.model_record.observed_calibration_fpr > 0.0:
        tight_evals = AnomalyEvaluationService(isolated_workspace).evaluate_all()
        if_eval = next(
            e
            for e in tight_evals
            if e.pipeline_name == "orders_ingestion"
            and e.detector_name == "isolation_forest"
        )
        assert if_eval.calibration_status == "FPR_EXCEEDS_TARGET"


def test_provenance_separation_and_production_guard() -> None:
    # Allowed: local execution on synthetic demo or public data
    ok_demo = ProvenanceConfig(
        execution_observation_provenance=ExecutionProvenance.OBSERVED_LOCAL_EXECUTION,
        business_data_provenance=BusinessDataProvenance.SYNTHETIC_DEMO,
    )
    assert ok_demo.business_data_provenance == BusinessDataProvenance.SYNTHETIC_DEMO

    ok_public = ProvenanceConfig(
        execution_observation_provenance=ExecutionProvenance.OBSERVED_LOCAL_EXECUTION,
        business_data_provenance=BusinessDataProvenance.PUBLIC_DATA,
    )
    assert ok_public.business_data_provenance == BusinessDataProvenance.PUBLIC_DATA

    # Rejected: local execution claiming PRODUCTION_DATA
    with pytest.raises(ValueError, match="PRODUCTION_DATA"):
        ProvenanceConfig(
            execution_observation_provenance=ExecutionProvenance.OBSERVED_LOCAL_EXECUTION,
            business_data_provenance=BusinessDataProvenance.PRODUCTION_DATA,
        )

    # Rejected: build_live_pipeline_observation refuses PRODUCTION_DATA for local execution
    with pytest.raises(ValueError, match="PRODUCTION_DATA"):
        build_live_pipeline_observation(
            {
                "run_id": "r1",
                "pipeline_name": "orders_ingestion",
                "end_timestamp": "2026-10-01T00:00:00Z",
                "execution_duration": 0.4,
                "records_read": 1000,
                "records_written": 1000,
            },
            execution_provenance="OBSERVED_LOCAL_EXECUTION",
            business_data_provenance="PRODUCTION_DATA",
        )

    # Allowed local synthetic observation preserves both provenance axes separately
    obs = build_live_pipeline_observation(
        {
            "run_id": "r2",
            "pipeline_name": "orders_ingestion",
            "end_timestamp": "2026-10-01T00:00:00Z",
            "execution_duration": 0.4,
            "records_read": 1000,
            "records_written": 1000,
        },
        execution_provenance="OBSERVED_LOCAL_EXECUTION",
        business_data_provenance="SYNTHETIC_DEMO",
    )
    assert obs.source_type == "LIVE"
    assert obs.execution_provenance == "OBSERVED_LOCAL_EXECUTION"
    assert obs.business_data_provenance == "SYNTHETIC_DEMO"

    with pytest.raises(ValueError, match="PRODUCTION_DATA"):
        extract_live_business_observations(
            Path("nonexistent_gold.parquet"),
            Path("nonexistent_orders.parquet"),
            execution_provenance="OBSERVED_LOCAL_EXECUTION",
            business_data_provenance="PRODUCTION_DATA",
        )


def test_legacy_database_migration_preserves_records_and_backfills_provenance(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "legacy_traceguard.db"
    with sqlite3.connect(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE pipeline_definitions (
                pipeline_name TEXT PRIMARY KEY,
                layer TEXT NOT NULL,
                upstream_dependencies TEXT NOT NULL,
                config_metadata TEXT,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE pipeline_runs (
                run_id TEXT PRIMARY KEY,
                pipeline_name TEXT NOT NULL,
                execution_status TEXT NOT NULL,
                start_timestamp TEXT NOT NULL,
                end_timestamp TEXT,
                execution_duration REAL,
                records_read INTEGER NOT NULL DEFAULT 0,
                records_written INTEGER NOT NULL DEFAULT 0,
                number_of_invalid_records INTEGER NOT NULL DEFAULT 0,
                duplicate_percentage REAL NOT NULL DEFAULT 0.0,
                null_percentage REAL NOT NULL DEFAULT 0.0,
                schema_fingerprint TEXT,
                fault_scenario TEXT,
                error_message TEXT,
                execution_metadata TEXT
            );
            CREATE TABLE quality_results (
                check_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                pipeline_name TEXT NOT NULL,
                check_name TEXT NOT NULL,
                dataset_name TEXT NOT NULL,
                check_status TEXT NOT NULL,
                observed_value TEXT NOT NULL,
                expected_value TEXT NOT NULL,
                failure_message TEXT,
                executed_at TEXT NOT NULL
            );
            CREATE TABLE incidents (
                incident_id TEXT PRIMARY KEY,
                pipeline_name TEXT NOT NULL,
                run_id TEXT NOT NULL,
                incident_type TEXT NOT NULL,
                severity TEXT NOT NULL,
                description TEXT NOT NULL,
                observed_at TEXT NOT NULL,
                incident_status TEXT NOT NULL DEFAULT 'OPEN',
                evidence_json TEXT
            );
            CREATE TABLE telemetry_observations (
                observation_id TEXT PRIMARY KEY,
                observation_kind TEXT NOT NULL,
                pipeline_name TEXT,
                observation_timestamp TEXT NOT NULL,
                observation_date TEXT NOT NULL,
                source_type TEXT NOT NULL,
                scenario_name TEXT NOT NULL,
                anomaly_label INTEGER
            );
            CREATE TABLE anomaly_models (
                model_id TEXT PRIMARY KEY,
                pipeline_name TEXT NOT NULL,
                algorithm TEXT NOT NULL,
                model_version TEXT NOT NULL,
                training_source_type TEXT NOT NULL,
                training_timestamp TEXT NOT NULL,
                training_observation_count INTEGER NOT NULL,
                calibration_observation_count INTEGER NOT NULL DEFAULT 0,
                feature_names TEXT NOT NULL,
                hyperparameters TEXT NOT NULL,
                model_file_path TEXT NOT NULL,
                status TEXT NOT NULL,
                is_active INTEGER NOT NULL DEFAULT 1
            );
            CREATE TABLE anomaly_scores (
                anomaly_id TEXT PRIMARY KEY,
                observation_id TEXT NOT NULL,
                observation_kind TEXT NOT NULL,
                pipeline_name TEXT,
                detector_name TEXT NOT NULL,
                model_version TEXT NOT NULL,
                anomaly_score REAL NOT NULL,
                configured_threshold REAL NOT NULL,
                is_anomaly INTEGER NOT NULL,
                severity TEXT NOT NULL,
                anomaly_type TEXT NOT NULL,
                detection_timestamp TEXT NOT NULL,
                detection_source TEXT NOT NULL,
                source_type TEXT NOT NULL
            );
            CREATE TABLE anomaly_evaluations (
                evaluation_id TEXT PRIMARY KEY,
                pipeline_name TEXT NOT NULL,
                detector_name TEXT NOT NULL,
                model_version TEXT NOT NULL,
                dataset_type TEXT NOT NULL,
                evaluated_at TEXT NOT NULL,
                total_test_observations INTEGER NOT NULL,
                true_positives INTEGER NOT NULL,
                false_positives INTEGER NOT NULL,
                false_negatives INTEGER NOT NULL,
                true_negatives INTEGER NOT NULL,
                confusion_matrix TEXT NOT NULL
            );
            CREATE TABLE anomaly_configurations (
                config_id TEXT PRIMARY KEY,
                config_name TEXT NOT NULL,
                config_yaml_hash TEXT NOT NULL,
                config_payload TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            INSERT INTO telemetry_observations VALUES (
                'legacy-sim-1', 'PIPELINE', 'orders_ingestion',
                '2026-09-01T00:00:00Z', '2026-09-01', 'SIMULATED', 'normal', 0
            );
            INSERT INTO telemetry_observations VALUES (
                'legacy-live-1', 'PIPELINE', 'orders_ingestion',
                '2026-09-02T00:00:00Z', '2026-09-02', 'LIVE', 'observed', NULL
            );
            INSERT INTO anomaly_models VALUES (
                'legacy-model-1', 'orders_ingestion', 'IsolationForest', 'if-v0',
                'SIMULATED', '2026-09-01T00:00:00Z', 100, 30, '[]', '{}',
                'models/m.joblib', 'TRAINED', 1
            );
            INSERT INTO anomaly_scores VALUES (
                'legacy-anom-1', 'legacy-live-1', 'PIPELINE', 'orders_ingestion',
                'statistical_robust_z', 'v0', 4.5, 3.5, 1, 'HIGH', 'VOLUME_DROP',
                '2026-09-02T00:01:00Z', 'PIPELINE_MONITOR', 'LIVE'
            );
            INSERT INTO anomaly_evaluations VALUES (
                'legacy-eval-1', 'orders_ingestion', 'statistical_robust_z', 'v0',
                'SIMULATED_HOLDOUT', '2026-09-01T00:00:00Z', 50, 5, 1, 1, 43,
                '[[43,1],[1,5]]'
            );
            """
        )

    initialize_database(db_path)

    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        obs_rows = {
            r["observation_id"]: dict(r)
            for r in conn.execute("SELECT * FROM telemetry_observations").fetchall()
        }
        assert obs_rows["legacy-sim-1"]["execution_provenance"] == "SIMULATED_TELEMETRY"
        assert obs_rows["legacy-sim-1"]["business_data_provenance"] == "SYNTHETIC_DEMO"
        assert obs_rows["legacy-live-1"]["execution_provenance"] == "OBSERVED_LOCAL_EXECUTION"
        assert obs_rows["legacy-live-1"]["business_data_provenance"] == "SYNTHETIC_DEMO"

        score_row = dict(
            conn.execute(
                "SELECT * FROM anomaly_scores WHERE anomaly_id = 'legacy-anom-1'"
            ).fetchone()
        )
        assert score_row["execution_provenance"] == "OBSERVED_LOCAL_EXECUTION"
        assert score_row["business_data_provenance"] == "SYNTHETIC_DEMO"
        assert score_row["detector_operational_status"] == "ACTIVE"

        model_row = dict(
            conn.execute(
                "SELECT * FROM anomaly_models WHERE model_id = 'legacy-model-1'"
            ).fetchone()
        )
        assert model_row["execution_provenance"] == "SIMULATED_TELEMETRY"

        eval_row = dict(
            conn.execute(
                "SELECT * FROM anomaly_evaluations WHERE evaluation_id = 'legacy-eval-1'"
            ).fetchone()
        )
        assert eval_row["execution_provenance"] == "SIMULATED_TELEMETRY"


def test_dashboard_snapshot_governance_and_streamlit_render(
    isolated_workspace: TraceGuardConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)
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
        engine.train_pipeline_model(pname, pd.DataFrame(rows), ml_repo)

    AnomalyEvaluationService(isolated_workspace).evaluate_all()
    AnomalyScoringService(isolated_workspace).detect_with_status(source="simulated")

    # Add a minimal gold file so dashboard overview renders completely
    write_parquet(
        pd.DataFrame(
            [
                {
                    "order_date": "2026-10-01",
                    "transaction_count": 100,
                    "daily_revenue": 5000.0,
                    "average_order_value": 50.0,
                    "total_unique_customers": 80,
                }
            ]
        ),
        isolated_workspace.storage.gold_dir / "daily_revenue.parquet",
    )

    snapshot = load_dashboard_snapshot(isolated_workspace.project_root)
    assert not snapshot.governance_table.empty
    assert set(snapshot.governance_table["Operational Status"]) >= {"ACTIVE", "ADVISORY_ONLY"}
    assert snapshot.provenance_summary["configured_execution_provenance"] == (
        "OBSERVED_LOCAL_EXECUTION"
    )
    assert snapshot.provenance_summary["configured_business_data_provenance"] == "SYNTHETIC_DEMO"

    # Smoke-test Streamlit AppTest against isolated workspace
    monkeypatch.chdir(isolated_workspace.project_root)
    repo_root = Path(__file__).resolve().parent.parent
    app_path = repo_root / "src" / "traceguard" / "dashboard" / "app.py"
    at = AppTest.from_file(str(app_path), default_timeout=30)
    at.run()
    assert not at.exception
