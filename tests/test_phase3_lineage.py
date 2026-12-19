"""Comprehensive Phase 3 tests for lineage, versioning, impact analysis, CLI, & dashboard."""

from __future__ import annotations

import json
import sqlite3
import uuid
from pathlib import Path

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest
from typer.testing import CliRunner

from traceguard.cli import app
from traceguard.config.loader import ConfigurationError, TraceGuardConfig, load_config
from traceguard.dashboard.data_service import load_dashboard_snapshot
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.lineage.column_lineage import ColumnLineageService
from traceguard.lineage.graph import GraphEdge, GraphNode, LineageGraph
from traceguard.lineage.impact_analyzer import ImpactAnalyzer
from traceguard.lineage.models import ImpactClassification
from traceguard.lineage.registry import DatasetRegistry
from traceguard.metadata.database import initialize_database
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.repository import MetadataRepository
from traceguard.pipelines.runner import run_all_pipelines
from traceguard.storage.parquet_io import read_parquet, write_parquet

runner = CliRunner()


def _configure_small_thresholds(cfg: TraceGuardConfig) -> None:
    cfg.quality_config.datasets["customers"].record_count.warning_min = 40
    cfg.quality_config.datasets["customers"].record_count.fail_min = 30
    cfg.quality_config.datasets["orders"].record_count.warning_min = 180
    cfg.quality_config.datasets["orders"].record_count.fail_min = 150
    cfg.quality_config.datasets["daily_revenue"].record_count.warning_min = 1
    cfg.quality_config.datasets["daily_revenue"].record_count.fail_min = 1


def test_dataset_discovery_registration_deduplication_and_schema_drift(
    isolated_workspace: TraceGuardConfig,
) -> None:
    generate_demo_data(
        isolated_workspace.storage.raw_dir,
        seed=42,
        days=7,
        num_customers=50,
        num_orders=200,
    )
    repo = LineageMetadataRepository(isolated_workspace.storage.metadata_db)
    registry = DatasetRegistry(isolated_workspace, repo)

    first = registry.discover_and_register_all()
    assert first.registered_datasets >= 9
    assert first.declared_edges_synced >= 9

    datasets = repo.list_datasets()
    ids = {d["dataset_id"] for d in datasets}
    assert {"raw.customers", "bronze.customers", "silver.customers", "gold.daily_revenue"} <= ids

    raw_orders = repo.get_dataset("raw.orders")
    assert raw_orders is not None
    assert raw_orders["storage_layer"] == "RAW"
    assert raw_orders["file_format"] == "csv"
    assert raw_orders["row_count"] == 200
    assert "transaction_amount" in raw_orders["detected_columns"]
    assert raw_orders["schema_fingerprint"]

    # Re-running discovery does not duplicate canonical datasets
    second = registry.discover_and_register_all()
    assert second.registered_datasets == 0
    assert len(repo.list_datasets()) == len(datasets)

    # Register an extra isolated parquet dataset and mutate raw.orders schema to verify detection
    extra_path = isolated_workspace.storage.gold_dir / "external_summary.parquet"
    write_parquet(pd.DataFrame([{"metric_key": "m1", "metric_val": 42.0}]), extra_path)
    mutated_df = pd.read_csv(isolated_workspace.storage.raw_dir / "orders.csv")
    mutated_df["unexpected_col"] = "extra"
    mutated_df.to_csv(isolated_workspace.storage.raw_dir / "orders.csv", index=False)

    third = registry.discover_and_register_all()
    assert third.registered_datasets == 1
    assert any(c["dataset_id"] == "raw.orders" for c in third.schema_changes)

    graph = LineageGraph.from_repository(repo)
    isolated_labels = {n.label for n in graph.isolated_datasets()}
    assert "gold.external_summary" in isolated_labels


def test_runtime_lineage_capture_static_vs_observed_and_openlineage_events(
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

    records = run_all_pipelines(config=isolated_workspace)
    assert all(r.execution_status == "SUCCESS" for r in records)

    repo = LineageMetadataRepository(isolated_workspace.storage.metadata_db)
    lineage_runs = repo.list_lineage_runs()
    assert len(lineage_runs) == 3
    for lr in lineage_runs:
        assert lr["execution_provenance"] == "OBSERVED_LOCAL_EXECUTION"
        assert lr["business_data_provenance"] == "SYNTHETIC_DEMO"

    # Verify edges promoted from DECLARED to DECLARED_AND_OBSERVED on execution
    edges = repo.list_edges()
    consumes_orders = next(
        e
        for e in edges
        if e["source_node_id"] == "dataset:raw.orders"
        and e["target_node_id"] == "pipeline:orders_ingestion"
    )
    assert consumes_orders["origin"] == "DECLARED_AND_OBSERVED"

    # Verify exact run inputs & outputs captured for daily_revenue_mart
    gold_run = next(r for r in records if r.pipeline_name == "daily_revenue_mart")
    gold_inputs = repo.list_run_inputs(gold_run.run_id)
    gold_outputs = repo.list_run_outputs(gold_run.run_id)
    assert {i["dataset_id"] for i in gold_inputs} == {"silver.customers", "silver.orders"}
    assert all(i["dataset_version_id"] is not None for i in gold_inputs)
    assert len(gold_outputs) == 1
    assert gold_outputs[0]["dataset_id"] == "gold.daily_revenue"
    assert gold_outputs[0]["version_status"] == "VALID"

    # Verify OpenLineage-compatible JSON events (START + COMPLETE per pipeline)
    event_files = sorted(isolated_workspace.storage.lineage_events_dir.glob("*.json"))
    assert len(event_files) >= 6
    parsed_events = [json.loads(p.read_text(encoding="utf-8")) for p in event_files]
    complete_gold = next(
        ev
        for ev in parsed_events
        if ev["eventType"] == "COMPLETE" and ev["job"]["name"] == "daily_revenue_mart"
    )
    # Valid UUID runId + snake_case OpenLineage custom facet + schema facet present
    uuid.UUID(complete_gold["run"]["runId"])
    assert complete_gold["run"]["facets"]["traceguard_metadata"]["traceguard_run_id"] == (
        gold_run.run_id
    )
    assert complete_gold["outputs"][0]["facets"]["schema"]["fields"]
    assert complete_gold["outputs"][0]["outputFacets"]["outputStatistics"]["rowCount"] == (
        gold_outputs[0]["record_count"]
    )


def test_graph_traversal_paths_cycle_detection_and_column_lineage(
    isolated_workspace: TraceGuardConfig,
) -> None:
    repo = LineageMetadataRepository(isolated_workspace.storage.metadata_db)
    DatasetRegistry(isolated_workspace, repo).discover_and_register_all()
    col_svc = ColumnLineageService(isolated_workspace, repo)
    col_svc.sync_declared_mappings()

    graph = LineageGraph.from_repository(repo)

    # Downstream and transitive paths from raw.orders -> gold.daily_revenue
    downstream_ds = [d["label"] for d in graph.downstream_datasets("raw.orders")]
    assert "bronze.orders" in downstream_ds
    assert "silver.orders" in downstream_ds
    assert "gold.daily_revenue" in downstream_ds

    # Upstream from gold.daily_revenue reaches both raw datasets and intermediate layers
    upstream_ds = [u["label"] for u in graph.upstream_datasets("gold.daily_revenue")]
    assert {"silver.orders", "silver.customers", "raw.orders", "raw.customers"} <= set(
        upstream_ds
    )

    paths = graph.find_paths("raw.orders", "gold.daily_revenue")
    assert len(paths) >= 1
    assert any(
        "[orders_ingestion]" in p["formatted_path"]
        and "[daily_revenue_mart]" in p["formatted_path"]
        for p in paths
    )
    assert graph.detect_cycles() == []

    # Cycle detection on synthetic cyclic graph
    cyclic_graph = LineageGraph(
        nodes={
            "dataset:a": GraphNode("dataset:a", "DATASET", "a"),
            "pipeline:p": GraphNode("pipeline:p", "PIPELINE", "p"),
            "dataset:b": GraphNode("dataset:b", "DATASET", "b"),
        },
        edges=[
            GraphEdge("e1", "dataset:a", "pipeline:p", "p", "CONSUMES", "DECLARED"),
            GraphEdge("e2", "pipeline:p", "dataset:b", "p", "PRODUCES", "DECLARED"),
            GraphEdge("e3", "dataset:b", "dataset:a", "p", "PRODUCES", "DECLARED"),
        ],
    )
    cycles = cyclic_graph.detect_cycles()
    assert len(cycles) == 1
    assert "Cyclic lineage dependency detected" in cycles[0].message

    # Column-level one-to-many & multi-source dependencies
    amt_trace = col_svc.trace_column_lineage(
        dataset_id="raw.orders", column_name="transaction_amount", direction="downstream"
    )
    targets = {
        (m["target_dataset"], m["target_column"], m["transformation_type"])
        for m in amt_trace["downstream_mappings"]
    }
    assert ("silver.orders", "transaction_amount", "CAST") in targets
    assert ("gold.daily_revenue", "daily_revenue", "AGGREGATION") in targets
    assert ("gold.daily_revenue", "average_order_value", "AGGREGATION") in targets

    # Gold.total_customers depends on silver.customers & silver.orders customer_id
    gold_cust_trace = col_svc.trace_column_lineage(
        dataset_id="gold.daily_revenue", column_name="total_customers", direction="upstream"
    )
    direct_sources = {
        (m["source_dataset"], m["source_column"], m["transformation_type"])
        for m in gold_cust_trace["upstream_mappings"]
        if m["target_dataset"] == "gold.daily_revenue"
    }
    assert ("silver.customers", "customer_id", "AGGREGATION") in direct_sources
    assert ("silver.orders", "customer_id", "JOIN") in direct_sources

    # Unexplained runtime column maps safely to UNKNOWN
    col_svc.record_runtime_column_observations(
        pipeline_name="orders_ingestion",
        input_columns_by_dataset={"raw.orders": ["order_id"]},
        output_columns_by_dataset={"bronze.orders": ["order_id", "mystery_drift_col"]},
    )
    drift_maps = [
        m
        for m in repo.list_column_mappings(
            dataset_id="bronze.orders", column_name="mystery_drift_col"
        )
        if m["target_column"] == "mystery_drift_col"
    ]
    assert len(drift_maps) == 1
    assert drift_maps[0]["transformation_type"] == "UNKNOWN"


def test_version_history_failure_preservation_recovery_and_impact_classification(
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

    # Run 1 (v1): all pipelines succeed -> VALID Bronze, Silver, Gold versions
    run1_records = run_all_pipelines(config=isolated_workspace)
    assert all(r.execution_status == "SUCCESS" for r in run1_records)

    repo = LineageMetadataRepository(isolated_workspace.storage.metadata_db)
    meta_repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    v1_silver_orders = repo.get_latest_valid_version("silver.orders")
    v1_gold = repo.get_latest_valid_version("gold.daily_revenue")
    assert v1_silver_orders is not None
    assert v1_gold is not None

    # Potential impact when no failure has occurred yet
    analyzer = ImpactAnalyzer(isolated_workspace, repo, meta_repo)
    pre_snap = analyzer.analyze(dataset_id="raw.orders")
    assert "bronze.orders" in pre_snap.direct_downstream_datasets
    assert "silver.orders" in pre_snap.direct_downstream_datasets
    assert "gold.daily_revenue" in pre_snap.transitive_downstream_datasets
    assert "gold.daily_revenue" in pre_snap.affected_business_outputs
    assert pre_snap.max_impact_depth == 2
    assert any(
        it.asset_id == "silver.orders"
        and it.impact_classification == ImpactClassification.POTENTIALLY_IMPACTED
        for it in pre_snap.impacted_items
    )

    # Run 2 (v2): fault=null_spike causes orders_ingestion FAILED & blocks daily_revenue_mart
    run2_records = run_all_pipelines(
        config=isolated_workspace, fault="null_spike", fault_target="orders_ingestion"
    )
    run2_map = {r.pipeline_name: r for r in run2_records}
    assert run2_map["orders_ingestion"].execution_status == "FAILED"
    assert run2_map["daily_revenue_mart"].execution_status == "FAILED"

    # Previous VALID versions are preserved and point-in-time queryable!
    assert (
        repo.get_latest_valid_version("silver.orders")["dataset_version_id"]
        == v1_silver_orders["dataset_version_id"]
    )
    assert (
        repo.get_latest_valid_version("gold.daily_revenue")["dataset_version_id"]
        == v1_gold["dataset_version_id"]
    )
    assert (
        repo.get_version_at_or_before("silver.orders", v1_silver_orders["created_timestamp"])[
            "dataset_version_id"
        ]
        == v1_silver_orders["dataset_version_id"]
    )

    bronze_versions = repo.list_dataset_versions("bronze.orders")
    assert [v["version_status"] for v in bronze_versions[:2]] == ["INVALID", "VALID"]
    quarantine_versions = repo.list_dataset_versions("quarantine.orders")
    assert len(quarantine_versions) >= 1
    assert quarantine_versions[0]["version_status"] == "QUARANTINED"

    # FAIL OpenLineage events generated for failed run
    fail_events = sorted(isolated_workspace.storage.lineage_events_dir.glob("*_FAIL.json"))
    assert len(fail_events) >= 2

    # Incident impact snapshot & associations preserve original incident descriptions/statuses
    incidents = meta_repo.list_incidents()
    orders_inc = next(i for i in incidents if i["pipeline_name"] == "orders_ingestion")
    orig_desc = orders_inc["description"]
    inc_impacts = repo.list_incident_impacts(orders_inc["incident_id"])
    assert len(inc_impacts) >= 1
    assert any(
        imp["impacted_asset_id"] == "bronze.orders"
        and imp["impact_classification"] == "CONFIRMED_IMPACTED"
        for imp in inc_impacts
    )
    # Blocked daily_revenue_mart: DEPENDENCY_BLOCKED operationally, POTENTIALLY_IMPACTED data;
    # Gold version remained preserved v1 VALID (OUTPUT_NOT_REFRESHED, stale risk)
    assert any(
        imp["impacted_asset_id"] == "daily_revenue_mart"
        and imp["operational_status"] == "DEPENDENCY_BLOCKED"
        and imp["impact_classification"] == "POTENTIALLY_IMPACTED"
        for imp in inc_impacts
    )
    assert any(
        imp["impacted_asset_id"] == "gold.daily_revenue"
        and imp["operational_status"] == "OUTPUT_NOT_REFRESHED"
        and imp["impact_classification"] == "POTENTIALLY_IMPACTED"
        and imp["is_stale"] == 1
        and imp["preserved_valid_version_id"] == v1_gold["dataset_version_id"]
        for imp in inc_impacts
    )
    # Verify original incident remains OPEN with unchanged description
    refreshed_inc = next(
        i for i in meta_repo.list_incidents() if i["incident_id"] == orders_inc["incident_id"]
    )
    assert refreshed_inc["description"] == orig_desc
    assert refreshed_inc["incident_status"] == "OPEN"

    # Run 3 (v3): clean recovery run produces new VALID versions and updates classification
    run3_records = run_all_pipelines(config=isolated_workspace)
    assert all(r.execution_status == "SUCCESS" for r in run3_records)
    v3_silver = repo.get_latest_valid_version("silver.orders")
    v3_gold = repo.get_latest_valid_version("gold.daily_revenue")
    assert v3_silver is not None
    assert v3_silver["dataset_version_id"] != v1_silver_orders["dataset_version_id"]
    assert v3_gold is not None
    assert v3_gold["dataset_version_id"] != v1_gold["dataset_version_id"]

    recovery_snap = analyzer.analyze(incident_id=orders_inc["incident_id"])
    assert any(
        it.asset_id == "gold.daily_revenue"
        and it.impact_classification == ImpactClassification.VALIDATED_RECOVERED
        for it in recovery_snap.impacted_items
    )
    # Verify Gold data itself has clean intact row count after recovery
    gold_after = read_parquet(isolated_workspace.storage.gold_dir / "daily_revenue.parquet")
    assert int(gold_after["transaction_count"].sum()) == 200


def test_invalid_lineage_config_rejected_at_startup(tmp_path: Path) -> None:
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    repo_root = Path(__file__).resolve().parent.parent
    (cfg_dir / "pipelines.yaml").write_text(
        (repo_root / "config" / "pipelines.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (cfg_dir / "quality_rules.yaml").write_text(
        (repo_root / "config" / "quality_rules.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (cfg_dir / "lineage.yaml").write_text(
        """
version: "1.0"
datasets:
  raw.orders:
    dataset_name: orders
    path: data/raw/orders.csv
    storage_layer: RAW
pipelines:
  orders_ingestion:
    inputs:
      - missing.dataset
    outputs: []
""",
        encoding="utf-8",
    )
    with pytest.raises(ConfigurationError, match="missing.dataset"):
        load_config(tmp_path)


def test_phase3_migration_preserves_phase1_to_2_2_database(tmp_path: Path) -> None:
    db_path = tmp_path / "phase2_2_existing.db"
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
            INSERT INTO pipeline_definitions VALUES (
                'orders_ingestion', 'orders', 'Orders', '[]', '{}', '2026-12-01T00:00:00Z'
            );
            INSERT INTO pipeline_runs VALUES (
                'run-keep-1', 'orders_ingestion', 'FAILED', '2026-12-01T00:00:00Z',
                '2026-12-01T00:00:02Z', 2.0, 100, 0, 20, 0.0, 20.0, 'fp1',
                'null_spike', 'Null check failed', '{}'
            );
            INSERT INTO incidents VALUES (
                'inc-keep-1', 'orders_ingestion', 'run-keep-1', 'NULL_SPIKE',
                'HIGH', 'Existing prior incident', '2026-12-01T00:00:02Z', 'OPEN', '{}'
            );
            """
        )

    initialize_database(db_path)

    with sqlite3.connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM pipeline_runs").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM incidents").fetchone()[0] == 1
        tables = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'lineage_%'"
            ).fetchall()
        }
        assert tables == {
            "lineage_datasets",
            "lineage_pipeline_runs",
            "lineage_dataset_versions",
            "lineage_inputs",
            "lineage_outputs",
            "lineage_edges",
            "lineage_column_mappings",
            "lineage_impact_snapshots",
            "lineage_incident_impacts",
        }


def test_lineage_cli_commands_and_dashboard_rendering(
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
    run_all_pipelines(config=isolated_workspace)

    root_arg = str(isolated_workspace.project_root)

    res_disc = runner.invoke(app, ["lineage", "discover", "--project-root", root_arg])
    assert res_disc.exit_code == 0, res_disc.output
    assert "Lineage discovery complete" in res_disc.output

    res_ds = runner.invoke(app, ["lineage", "datasets", "--project-root", root_arg])
    assert res_ds.exit_code == 0, res_ds.output
    assert "gold.daily_revenue" in res_ds.output

    res_graph = runner.invoke(app, ["lineage", "graph", "--project-root", root_arg])
    assert res_graph.exit_code == 0, res_graph.output
    assert "Lineage Graph:" in res_graph.output

    res_inspect = runner.invoke(
        app, ["lineage", "inspect", "--dataset", "silver.orders", "--project-root", root_arg]
    )
    assert res_inspect.exit_code == 0, res_inspect.output
    assert "silver.orders" in res_inspect.output

    res_up = runner.invoke(
        app,
        ["lineage", "upstream", "--dataset", "gold.daily_revenue", "--project-root", root_arg],
    )
    assert res_up.exit_code == 0, res_up.output
    assert "raw.orders" in res_up.output

    res_down = runner.invoke(
        app, ["lineage", "downstream", "--dataset", "raw.orders", "--project-root", root_arg]
    )
    assert res_down.exit_code == 0, res_down.output
    assert "gold.daily_revenue" in res_down.output

    res_imp = runner.invoke(
        app, ["lineage", "impact", "--dataset", "raw.orders", "--project-root", root_arg]
    )
    assert res_imp.exit_code == 0, res_imp.output
    assert "Impact Snapshot" in res_imp.output

    res_imp_col = runner.invoke(
        app,
        [
            "lineage",
            "impact",
            "--column",
            "silver.orders:transaction_amount",
            "--project-root",
            root_arg,
        ],
    )
    assert res_imp_col.exit_code == 0, res_imp_col.output
    assert "daily_revenue" in res_imp_col.output

    res_ver = runner.invoke(
        app, ["lineage", "versions", "--dataset", "silver.orders", "--project-root", root_arg]
    )
    assert res_ver.exit_code == 0, res_ver.output
    assert "VALID" in res_ver.output

    export_file = isolated_workspace.project_root / "exported_lineage.json"
    res_exp = runner.invoke(
        app,
        ["lineage", "export", "--output", str(export_file), "--project-root", root_arg],
    )
    assert res_exp.exit_code == 0, res_exp.output
    exported = json.loads(export_file.read_text(encoding="utf-8"))
    assert exported["summary"]["dataset_nodes"] >= 9

    snapshot = load_dashboard_snapshot(isolated_workspace.project_root)
    assert not snapshot.lineage_datasets.empty
    assert not snapshot.lineage_versions.empty
    assert not snapshot.lineage_column_mappings.empty

    monkeypatch.chdir(isolated_workspace.project_root)
    repo_root = Path(__file__).resolve().parent.parent
    app_path = repo_root / "src" / "traceguard" / "dashboard" / "app.py"
    at = AppTest.from_file(str(app_path), default_timeout=30).run()
    assert not at.exception, f"Dashboard raised exception: {at.exception}"
    headers = [h.value for h in at.header]
    assert "G. Data Lineage & Impact Analysis" in headers
