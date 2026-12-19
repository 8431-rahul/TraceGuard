"""Phase 3.1 tests for OpenLineage conformance and impact classification hardening."""

from __future__ import annotations

import copy
import json
import sqlite3
from pathlib import Path

import pytest
from jsonschema import ValidationError
from streamlit.testing.v1 import AppTest

from traceguard.config.loader import TraceGuardConfig
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.lineage.impact_analyzer import ImpactAnalyzer
from traceguard.lineage.models import ImpactClassification, OperationalImpactStatus
from traceguard.lineage.openlineage import (
    OPENLINEAGE_DATASET_FACET_URL,
    OPENLINEAGE_RUN_FACET_URL,
    OPENLINEAGE_SPEC_URL,
    validate_openlineage_event,
)
from traceguard.metadata.database import initialize_database
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.repository import MetadataRepository
from traceguard.pipelines.runner import run_all_pipelines


def _configure_small_thresholds(cfg: TraceGuardConfig) -> None:
    cfg.quality_config.datasets["customers"].record_count.warning_min = 40
    cfg.quality_config.datasets["customers"].record_count.fail_min = 30
    cfg.quality_config.datasets["orders"].record_count.warning_min = 180
    cfg.quality_config.datasets["orders"].record_count.fail_min = 150
    cfg.quality_config.datasets["daily_revenue"].record_count.warning_min = 1
    cfg.quality_config.datasets["daily_revenue"].record_count.fail_min = 1


def test_openlineage_event_schema_validation_and_custom_facet_conformance(
    isolated_workspace: TraceGuardConfig,
) -> None:
    _configure_small_thresholds(isolated_workspace)
    generate_demo_data(
        isolated_workspace.storage.raw_dir,
        seed=42,
        days=7,
        num_customers=50,
        num_orders=200,
    )
    run_all_pipelines(config=isolated_workspace)

    event_files = sorted(isolated_workspace.storage.lineage_events_dir.glob("*.json"))
    assert len(event_files) >= 6

    for ev_file in event_files:
        payload = json.loads(ev_file.read_text(encoding="utf-8"))
        # Offline JSON Schema validation succeeds on every emitted event
        validate_openlineage_event(payload)

        assert payload["schemaURL"] == OPENLINEAGE_SPEC_URL
        assert payload["eventType"] in {"START", "COMPLETE", "FAIL"}
        assert "eventTime" in payload
        assert "producer" in payload
        assert "run" in payload and "job" in payload

        # Snake-case custom run facet with mandatory _producer and valid versioned _schemaURL
        run_facets = payload["run"]["facets"]
        assert "traceguard_metadata" in run_facets
        assert "traceguardMetadata" not in run_facets
        tg_meta = run_facets["traceguard_metadata"]
        assert tg_meta["_producer"].startswith("urn:traceguard:")
        assert tg_meta["_schemaURL"] == OPENLINEAGE_RUN_FACET_URL
        assert "traceguard.local" not in tg_meta["_schemaURL"]

        # Output datasets preserve SchemaDatasetFacet, OutputStatistics, & snake_case version
        if payload["eventType"] == "COMPLETE" and payload["outputs"]:
            out_ds = payload["outputs"][0]
            assert "schema" in out_ds["facets"]
            assert "outputStatistics" in out_ds["outputFacets"]
            assert "traceguard_version" in out_ds["facets"]
            assert "traceguardVersion" not in out_ds["facets"]
            tg_ver = out_ds["facets"]["traceguard_version"]
            assert tg_ver["_producer"].startswith("urn:traceguard:")
            assert tg_ver["_schemaURL"] == OPENLINEAGE_DATASET_FACET_URL

    # Negative schema checks: reject missing mandatory fields, bad schemaURL, or camelCase facet
    sample = json.loads(event_files[-1].read_text(encoding="utf-8"))

    bad_missing_env = copy.deepcopy(sample)
    del bad_missing_env["eventTime"]
    with pytest.raises(ValidationError):
        validate_openlineage_event(bad_missing_env)

    bad_facet_meta = copy.deepcopy(sample)
    del bad_facet_meta["run"]["facets"]["traceguard_metadata"]["_schemaURL"]
    with pytest.raises(ValidationError):
        validate_openlineage_event(bad_facet_meta)

    bad_camel_facet = copy.deepcopy(sample)
    bad_camel_facet["run"]["facets"]["traceguardMetadata"] = bad_camel_facet["run"]["facets"].pop(
        "traceguard_metadata"
    )
    with pytest.raises(ValidationError):
        validate_openlineage_event(bad_camel_facet)


def test_operational_vs_data_impact_staleness_preservation_and_recovery(
    isolated_workspace: TraceGuardConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_small_thresholds(isolated_workspace)
    generate_demo_data(
        isolated_workspace.storage.raw_dir,
        seed=42,
        days=7,
        num_customers=50,
        num_orders=200,
    )

    # 1. Clean baseline run establishes valid Silver & Gold versions (v1)
    run1 = run_all_pipelines(config=isolated_workspace)
    assert all(r.execution_status == "SUCCESS" for r in run1)

    repo = LineageMetadataRepository(isolated_workspace.storage.metadata_db)
    meta_repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    v1_silver = repo.get_latest_valid_version("silver.orders")
    v1_gold = repo.get_latest_valid_version("gold.daily_revenue")
    assert v1_silver is not None and v1_gold is not None

    # 2. Inject duplicate_burst -> quality gate FAIL, blocks daily_revenue_mart
    run2 = run_all_pipelines(
        config=isolated_workspace, fault="duplicate_burst", fault_target="orders_ingestion"
    )
    r2_map = {r.pipeline_name: r for r in run2}
    assert r2_map["orders_ingestion"].execution_status == "FAILED"
    assert r2_map["daily_revenue_mart"].execution_status == "FAILED"

    orders_inc = next(
        i for i in meta_repo.list_incidents() if i["pipeline_name"] == "orders_ingestion"
    )
    analyzer = ImpactAnalyzer(isolated_workspace, repo, meta_repo)
    fail_snap = analyzer.analyze(incident_id=orders_inc["incident_id"])
    by_asset = {it.asset_id: it for it in fail_snap.impacted_items}

    # bronze.orders WAS written with INVALID data -> CONFIRMED_IMPACTED
    bronze_imp = by_asset["bronze.orders"]
    assert bronze_imp.impact_classification == ImpactClassification.CONFIRMED_IMPACTED
    assert bronze_imp.dataset_validity == "INVALID"

    # silver.orders was withheld on failure -> VALID v1 preserved, stale risk, POTENTIALLY_IMPACTED
    silver_imp = by_asset["silver.orders"]
    assert silver_imp.operational_status == OperationalImpactStatus.OUTPUT_NOT_REFRESHED
    assert silver_imp.impact_classification == ImpactClassification.POTENTIALLY_IMPACTED
    assert silver_imp.dataset_validity == "VALID"
    assert silver_imp.is_stale is True
    assert silver_imp.preserved_valid_version_id == v1_silver["dataset_version_id"]

    # daily_revenue_mart was blocked -> DEPENDENCY_BLOCKED operationally, NO assumed data corruption
    mart_imp = by_asset["daily_revenue_mart"]
    assert mart_imp.operational_status == OperationalImpactStatus.DEPENDENCY_BLOCKED
    assert mart_imp.impact_classification == ImpactClassification.POTENTIALLY_IMPACTED

    # gold.daily_revenue was NOT refreshed -> preserved v1 VALID, stale risk, POTENTIALLY_IMPACTED
    gold_imp = by_asset["gold.daily_revenue"]
    assert gold_imp.operational_status == OperationalImpactStatus.OUTPUT_NOT_REFRESHED
    assert gold_imp.impact_classification == ImpactClassification.POTENTIALLY_IMPACTED
    assert gold_imp.dataset_validity == "VALID"
    assert gold_imp.is_stale is True
    assert gold_imp.preserved_valid_version_id == v1_gold["dataset_version_id"]

    # 3. Clean replay restores all layers & validates recovery
    run3 = run_all_pipelines(config=isolated_workspace)
    assert all(r.execution_status == "SUCCESS" for r in run3)

    rec_snap = analyzer.analyze(incident_id=orders_inc["incident_id"])
    rec_by_asset = {it.asset_id: it for it in rec_snap.impacted_items}

    for aid in ("silver.orders", "daily_revenue_mart", "gold.daily_revenue"):
        assert rec_by_asset[aid].operational_status == OperationalImpactStatus.OPERATIONAL_NORMAL
        assert rec_by_asset[aid].impact_classification == ImpactClassification.VALIDATED_RECOVERED
        assert rec_by_asset[aid].is_stale is False

    # Dashboard renders Phase 3.1 separated impact sections without exception
    monkeypatch.chdir(isolated_workspace.project_root)
    repo_root = Path(__file__).resolve().parent.parent
    app_path = repo_root / "src" / "traceguard" / "dashboard" / "app.py"
    at = AppTest.from_file(str(app_path), default_timeout=30).run()
    assert not at.exception, f"Dashboard raised exception: {at.exception}"


def test_phase3_1_migration_preserves_phase3_0_incident_impacts(tmp_path: Path) -> None:
    db_path = tmp_path / "phase3_0.db"
    with sqlite3.connect(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE pipeline_definitions (
                pipeline_name TEXT PRIMARY KEY,
                dataset_name TEXT NOT NULL,
                description TEXT NOT NULL,
                depends_on_json TEXT NOT NULL,
                config_json TEXT NOT NULL,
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
                injected_fault TEXT,
                error_message TEXT,
                execution_metadata TEXT
            );
            CREATE TABLE quality_results (
                check_id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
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
                incident_status TEXT NOT NULL,
                evidence_json TEXT
            );
            CREATE TABLE telemetry_observations (
                observation_id TEXT PRIMARY KEY,
                observation_kind TEXT NOT NULL,
                pipeline_name TEXT,
                observation_timestamp TEXT NOT NULL,
                observation_date TEXT NOT NULL,
                source_type TEXT NOT NULL,
                scenario_name TEXT NOT NULL DEFAULT 'normal',
                anomaly_label INTEGER,
                source_run_id TEXT
            );
            CREATE TABLE anomaly_models (
                model_id TEXT PRIMARY KEY,
                pipeline_name TEXT NOT NULL,
                model_version TEXT NOT NULL,
                algorithm TEXT NOT NULL,
                training_timestamp TEXT NOT NULL,
                training_source_type TEXT NOT NULL,
                training_observation_count INTEGER NOT NULL,
                calibration_threshold REAL,
                features_json TEXT NOT NULL,
                hyperparameters_json TEXT NOT NULL,
                artifact_path TEXT NOT NULL,
                status TEXT NOT NULL,
                status_message TEXT NOT NULL,
                is_active INTEGER NOT NULL DEFAULT 1
            );
            CREATE TABLE anomaly_scores (
                anomaly_id TEXT PRIMARY KEY,
                observation_id TEXT NOT NULL,
                pipeline_name TEXT,
                detector_name TEXT NOT NULL,
                model_version TEXT NOT NULL,
                anomaly_score REAL NOT NULL,
                configured_threshold REAL NOT NULL,
                severity TEXT NOT NULL,
                anomaly_type TEXT NOT NULL,
                is_anomaly INTEGER NOT NULL,
                detection_timestamp TEXT NOT NULL,
                contributing_signals_json TEXT NOT NULL,
                observed_metrics_json TEXT NOT NULL,
                baseline_metrics_json TEXT NOT NULL,
                explanation TEXT NOT NULL,
                recommended_investigation TEXT NOT NULL,
                detection_source TEXT NOT NULL,
                source_type TEXT NOT NULL,
                incident_id TEXT
            );
            CREATE TABLE anomaly_evaluations (
                evaluation_id TEXT PRIMARY KEY,
                pipeline_name TEXT NOT NULL,
                detector_name TEXT NOT NULL,
                model_version TEXT NOT NULL,
                dataset_type TEXT NOT NULL,
                train_period TEXT NOT NULL,
                test_period TEXT NOT NULL,
                total_test_observations INTEGER NOT NULL,
                positive_count INTEGER NOT NULL,
                true_positives INTEGER NOT NULL,
                true_negatives INTEGER NOT NULL,
                false_positives INTEGER NOT NULL,
                false_negatives INTEGER NOT NULL,
                precision_score REAL,
                recall_score REAL,
                f1_score REAL,
                roc_auc REAL,
                pr_auc REAL,
                confusion_matrix_json TEXT NOT NULL,
                notes TEXT,
                evaluated_at TEXT NOT NULL
            );
            CREATE TABLE anomaly_configurations (
                config_id TEXT PRIMARY KEY,
                config_name TEXT NOT NULL UNIQUE,
                config_version TEXT NOT NULL,
                config_json TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE lineage_impact_snapshots (
                snapshot_id TEXT PRIMARY KEY,
                root_asset_id TEXT NOT NULL,
                root_asset_type TEXT NOT NULL,
                root_run_id TEXT,
                incident_id TEXT,
                direct_downstream_datasets_count INTEGER NOT NULL DEFAULT 0,
                transitive_downstream_datasets_count INTEGER NOT NULL DEFAULT 0,
                affected_pipelines_count INTEGER NOT NULL DEFAULT 0,
                affected_business_outputs_count INTEGER NOT NULL DEFAULT 0,
                max_impact_depth INTEGER NOT NULL DEFAULT 0,
                impact_summary_json TEXT NOT NULL,
                execution_provenance TEXT NOT NULL DEFAULT 'OBSERVED_LOCAL_EXECUTION',
                business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
                created_at TEXT NOT NULL
            );
            CREATE TABLE lineage_incident_impacts (
                impact_record_id TEXT PRIMARY KEY,
                snapshot_id TEXT NOT NULL,
                incident_id TEXT NOT NULL,
                root_pipeline_name TEXT NOT NULL,
                root_run_id TEXT NOT NULL,
                impacted_asset_id TEXT NOT NULL,
                impacted_asset_type TEXT NOT NULL,
                impact_classification TEXT NOT NULL,
                dependency_origin TEXT NOT NULL,
                impact_depth INTEGER NOT NULL DEFAULT 0,
                dependency_path TEXT NOT NULL,
                dataset_version_id TEXT,
                explanation TEXT NOT NULL,
                execution_provenance TEXT NOT NULL DEFAULT 'OBSERVED_LOCAL_EXECUTION',
                business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
                created_at TEXT NOT NULL
            );
            INSERT INTO pipeline_definitions VALUES (
                'orders_ingestion', 'orders', 'Orders', '[]', '{}', '2026-12-01T00:00:00Z'
            );
            INSERT INTO pipeline_runs VALUES (
                'run-old-1', 'orders_ingestion', 'FAILED', '2026-12-01T00:00:00Z',
                '2026-12-01T00:00:02Z', 2.0, 100, 0, 20, 0.0, 20.0, 'fp1',
                'null_spike', 'Null check failed', '{}'
            );
            INSERT INTO incidents VALUES (
                'inc-old-1', 'orders_ingestion', 'run-old-1', 'NULL_SPIKE',
                'HIGH', 'Existing prior incident', '2026-12-01T00:00:02Z', 'OPEN', '{}'
            );
            INSERT INTO lineage_impact_snapshots VALUES (
                'imp-old-1', 'inc-old-1', 'INCIDENT', 'run-old-1', 'inc-old-1',
                1, 1, 1, 1, 2, '{}', 'OBSERVED_LOCAL_EXECUTION', 'SYNTHETIC_DEMO',
                '2026-12-01T00:00:02Z'
            );
            INSERT INTO lineage_incident_impacts VALUES (
                'incimp-old-1', 'imp-old-1', 'inc-old-1', 'orders_ingestion', 'run-old-1',
                'silver.orders', 'DATASET', 'POTENTIALLY_IMPACTED', 'DECLARED_AND_OBSERVED',
                1, 'orders_ingestion -> silver.orders', 'ver-old-1', 'Historical record',
                'OBSERVED_LOCAL_EXECUTION', 'SYNTHETIC_DEMO', '2026-12-01T00:00:02Z'
            );
            """
        )

    initialize_database(db_path)

    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        row = dict(
            conn.execute(
                "SELECT * FROM lineage_incident_impacts WHERE impact_record_id = 'incimp-old-1'"
            ).fetchone()
        )
        assert row["impact_classification"] == "POTENTIALLY_IMPACTED"
        assert row["operational_status"] == "NONE"
        assert row["is_stale"] == 0
        assert "preserved_valid_version_id" in row
