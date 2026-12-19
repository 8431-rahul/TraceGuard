"""Integration tests for pipelines, dependencies, metadata, and Chaos Lab faults."""

from __future__ import annotations

import hashlib

import pytest

from traceguard.chaos_lab.injector import FaultScenario
from traceguard.config.loader import TraceGuardConfig
from traceguard.config.models import PipelineConfig
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.metadata.repository import MetadataRepository
from traceguard.pipelines.runner import (
    DependencyCycleError,
    resolve_execution_order,
    run_all_pipelines,
)
from traceguard.storage.parquet_io import read_parquet


def _configure_small_thresholds(cfg: TraceGuardConfig) -> None:
    """Adjust minimum record counts in memory for fast unit/integration tests."""
    cfg.quality_config.datasets["customers"].record_count.warning_min = 40
    cfg.quality_config.datasets["customers"].record_count.fail_min = 30
    cfg.quality_config.datasets["orders"].record_count.warning_min = 180
    cfg.quality_config.datasets["orders"].record_count.fail_min = 150
    cfg.quality_config.datasets["daily_revenue"].record_count.warning_min = 1
    cfg.quality_config.datasets["daily_revenue"].record_count.fail_min = 1


def _sha256_bytes(path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_dependency_order_and_cycle_detection() -> None:
    pipelines = {
        "daily_revenue_mart": PipelineConfig(
            description="Gold",
            dataset_name="daily_revenue",
            depends_on=["customers_ingestion", "orders_ingestion"],
        ),
        "customers_ingestion": PipelineConfig(description="Cust", dataset_name="customers"),
        "orders_ingestion": PipelineConfig(description="Ord", dataset_name="orders"),
    }
    order = resolve_execution_order(pipelines)
    assert order.index("customers_ingestion") < order.index("daily_revenue_mart")
    assert order.index("orders_ingestion") < order.index("daily_revenue_mart")

    cyclic = {
        "a": PipelineConfig(description="A", dataset_name="a", depends_on=["b"]),
        "b": PipelineConfig(description="B", dataset_name="b", depends_on=["a"]),
    }
    with pytest.raises(DependencyCycleError):
        resolve_execution_order(cyclic)


def test_full_pipeline_execution_and_metadata_persistence(
    isolated_workspace: TraceGuardConfig,
) -> None:
    _configure_small_thresholds(isolated_workspace)
    generate_demo_data(
        isolated_workspace.storage.raw_dir,
        seed=42,
        days=10,
        num_customers=50,
        num_orders=200,
    )

    records = run_all_pipelines(config=isolated_workspace)
    assert [r.pipeline_name for r in records] == [
        "customers_ingestion",
        "orders_ingestion",
        "daily_revenue_mart",
    ]
    assert all(r.execution_status == "SUCCESS" for r in records)

    assert (isolated_workspace.storage.bronze_dir / "customers.parquet").is_file()
    assert (isolated_workspace.storage.bronze_dir / "orders.parquet").is_file()
    assert (isolated_workspace.storage.silver_dir / "customers.parquet").is_file()
    assert (isolated_workspace.storage.silver_dir / "orders.parquet").is_file()
    gold_path = isolated_workspace.storage.gold_dir / "daily_revenue.parquet"
    assert gold_path.is_file()

    gold_df = read_parquet(gold_path)
    assert int(gold_df["transaction_count"].sum()) == 200

    repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    assert len(repo.list_runs()) == 3
    assert len(repo.list_incidents()) == 0
    assert len(repo.list_quality_results()) >= 15


def test_missing_raw_file_records_failure_and_blocks_downstream(
    isolated_workspace: TraceGuardConfig,
) -> None:
    _configure_small_thresholds(isolated_workspace)
    generate_demo_data(
        isolated_workspace.storage.raw_dir,
        seed=42,
        days=5,
        num_customers=50,
        num_orders=200,
    )
    (isolated_workspace.storage.raw_dir / "orders.csv").unlink()

    records = run_all_pipelines(config=isolated_workspace)
    by_name = {r.pipeline_name: r for r in records}

    assert by_name["customers_ingestion"].execution_status == "SUCCESS"
    assert by_name["orders_ingestion"].execution_status == "FAILED"
    assert by_name["daily_revenue_mart"].execution_status == "FAILED"
    assert "upstream dependencies failed" in (
        by_name["daily_revenue_mart"].error_message or ""
    ).lower()

    repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    incidents = repo.list_incidents()
    assert len(incidents) == 2
    assert {inc["pipeline_name"] for inc in incidents} == {
        "orders_ingestion",
        "daily_revenue_mart",
    }


@pytest.mark.parametrize(
    ("scenario", "expected_failed_check"),
    [
        (FaultScenario.SCHEMA_DRIFT, "schema_validation"),
        (FaultScenario.NULL_SPIKE, "null_percentage"),
        (FaultScenario.DUPLICATE_BURST, "duplicate_percentage"),
        (FaultScenario.VOLUME_DROP, "record_count"),
    ],
)
def test_chaos_lab_fault_scenarios_detected_without_mutating_raw(
    isolated_workspace: TraceGuardConfig,
    scenario: FaultScenario,
    expected_failed_check: str,
) -> None:
    _configure_small_thresholds(isolated_workspace)
    generate_demo_data(
        isolated_workspace.storage.raw_dir,
        seed=42,
        days=10,
        num_customers=50,
        num_orders=200,
    )

    raw_orders_path = isolated_workspace.storage.raw_dir / "orders.csv"
    raw_hash_before = _sha256_bytes(raw_orders_path)

    records = run_all_pipelines(config=isolated_workspace, fault=scenario.value, seed=42)
    raw_hash_after = _sha256_bytes(raw_orders_path)
    assert raw_hash_before == raw_hash_after

    by_name = {r.pipeline_name: r for r in records}
    orders_run = by_name["orders_ingestion"]
    assert orders_run.execution_status == "FAILED"
    assert orders_run.injected_fault == scenario.value
    assert by_name["daily_revenue_mart"].execution_status == "FAILED"

    staged_copy = isolated_workspace.storage.staging_dir / f"orders_fault_{scenario.value}.csv"
    evidence_file = isolated_workspace.storage.staging_dir / f"fault_evidence_{scenario.value}.json"
    assert staged_copy.is_file()
    assert evidence_file.is_file()

    repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    checks = repo.list_quality_results(run_id=orders_run.run_id)
    failed_checks = {c["check_name"] for c in checks if c["check_status"] == "FAIL"}
    assert expected_failed_check in failed_checks

    incidents = repo.list_incidents()
    assert any(
        inc["run_id"] == orders_run.run_id and inc["incident_type"] == scenario.value.upper()
        for inc in incidents
    )
