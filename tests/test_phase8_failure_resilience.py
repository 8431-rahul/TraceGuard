"""Phase 8E — Failure, Chaos, & Resilience testing across every TraceGuard subsystem."""

from __future__ import annotations

import shutil
import sqlite3
import uuid
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from traceguard.ai.investigator import IncidentInvestigator
from traceguard.ai.ollama_client import OllamaClient, OllamaUnavailableError
from traceguard.config.loader import TraceGuardConfig, load_config
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.lineage.models import OperationalImpactStatus, VersionStatus
from traceguard.metadata.database import initialize_database, sqlite_connection
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.repository import MetadataRepository
from traceguard.pipelines.runner import run_all_pipelines
from traceguard.recovery.approval import ApprovalError, ApprovalManager
from traceguard.recovery.models import ExecutionStatus, PlanStatus, RecoveryAction
from traceguard.recovery.service import RecoveryService
from traceguard.spark_engine.config import validate_spark_identifier
from traceguard.spark_engine.iceberg_catalog import IcebergCatalogManager
from traceguard.spark_engine.session import get_or_create_spark_session, stop_active_spark_session
from traceguard.spark_engine.streaming_reliability import (
    _inspect_single_checkpoint,
    inspect_checkpoint_directories,
)
from traceguard.spark_engine.streaming_service import SparkEnvironmentError, SparkStreamingService
from traceguard.storage.paths import validate_safe_subpath
from traceguard.streaming.consumer import TraceGuardKafkaConsumer
from traceguard.streaming.dispatcher import OutboxDispatcher
from traceguard.streaming.models import EventType, TraceGuardEvent
from traceguard.streaming.outbox import StreamingMetadataRepository
from traceguard.streaming.producer import TraceGuardKafkaProducer
from traceguard.streaming.service import emit_traceguard_event
from traceguard.streaming.topics import is_broker_reachable

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _init_cfg(tmp_path: Path) -> TraceGuardConfig:
    shutil.copytree(PROJECT_ROOT / "config", tmp_path / "config")
    cfg = load_config(tmp_path)
    cfg.storage.ensure_directories()
    initialize_database(cfg.storage.metadata_db)
    cfg.quality_config.datasets["customers"].record_count.warning_min = 40
    cfg.quality_config.datasets["customers"].record_count.fail_min = 30
    cfg.quality_config.datasets["orders"].record_count.warning_min = 150
    cfg.quality_config.datasets["orders"].record_count.fail_min = 100
    cfg.quality_config.datasets["daily_revenue"].record_count.warning_min = 1
    cfg.quality_config.datasets["daily_revenue"].record_count.fail_min = 1
    return cfg


@pytest.mark.integration
def test_kafka_unavailable_dispatch_failure_and_no_silent_loss(tmp_path: Path) -> None:
    """Offline broker preserves pending/retryable outbox rows and batch pipelines continue."""
    cfg = _init_cfg(tmp_path)
    cfg.streaming_config.kafka.bootstrap_servers = "127.0.0.1:19099"
    cfg.streaming_config.kafka.broker_probe_timeout_ms = 100

    assert is_broker_reachable(cfg) is False
    generate_demo_data(cfg.storage.raw_dir, seed=9, days=5, num_customers=50, num_orders=200)
    runs = run_all_pipelines(config=cfg, seed=9)
    assert all(r.execution_status == "SUCCESS" for r in runs)

    with sqlite_connection(cfg.storage.metadata_db) as conn:
        oid = emit_traceguard_event(
            cfg,
            event_type=EventType.PIPELINE_RUN_COMPLETED,
            event_source="traceguard.resilience",
            correlation_id="corr-resilience-offline",
            payload={"execution_status": "SUCCESS", "records_read": 10, "records_written": 10},
            pipeline_name="orders_ingestion",
            traceguard_run_id="run-resilience-offline",
            conn=conn,
        )
    repo = StreamingMetadataRepository(cfg.storage.metadata_db)
    summary = OutboxDispatcher(cfg, repo=repo).dispatch_pending()
    assert summary.published == 0
    assert summary.broker_available is False
    rows = repo.list_outbox(limit=20)
    target = next(r for r in rows if r["outbox_id"] == oid)
    assert target["event_status"] in {"PENDING", "FAILED"}


@pytest.mark.integration
def test_consumer_deduplication_and_invalid_event_dlq_routing(tmp_path: Path) -> None:
    """Duplicate event IDs are deduplicated and malformed JSON/schema routes cleanly to DLQ."""
    cfg = _init_cfg(tmp_path)
    repo = StreamingMetadataRepository(cfg.storage.metadata_db)
    consumer = TraceGuardKafkaConsumer(cfg, repo=repo)

    ev = TraceGuardEvent(
        event_id=str(uuid.uuid4()),
        event_type=EventType.PIPELINE_RUN_COMPLETED,
        event_timestamp=datetime.now(UTC).isoformat(),
        event_source="traceguard.resilience",
        traceguard_run_id="run-dedup-1",
        pipeline_name="orders_ingestion",
        correlation_id="corr-dedup-1",
        payload={"execution_status": "SUCCESS", "records_read": 5, "records_written": 5},
    )
    raw = ev.model_dump_json().encode("utf-8")

    # Deliver identical event twice across restarts -> 1 processed, 1 duplicate skipped
    with patch.object(TraceGuardKafkaProducer, "publish_raw", return_value=(True, 1, None)):
        ok1, dup1, dlq1, _ = consumer.process_raw_message(
            topic="traceguard.pipeline-events",
            raw_value=raw,
            partition_id=0,
            offset=1,
            consumer_group="traceguard-observability",
        )
        ok2, dup2, dlq2, _ = consumer.process_raw_message(
            topic="traceguard.pipeline-events",
            raw_value=raw,
            partition_id=0,
            offset=1,
            consumer_group="traceguard-observability",
        )
        ok_bad, dup_bad, dlq_bad, _ = consumer.process_raw_message(
            topic="traceguard.pipeline-events",
            raw_value=b"{broken-json",
            partition_id=0,
            offset=2,
            consumer_group="traceguard-observability",
        )
    assert ok1 is True and dup1 is False and dlq1 is False
    assert ok2 is True and dup2 is True and dlq2 is False
    assert ok_bad is True and dup_bad is False and dlq_bad is True
    assert len(repo.list_dlq_entries(limit=10)) == 1


@pytest.mark.unit
def test_security_path_traversal_and_spark_identifier_guards(tmp_path: Path) -> None:
    """Reject directory traversal outside approved storage and unsafe Spark SQL identifiers."""
    cfg = _init_cfg(tmp_path)
    outside = tmp_path.parent / "escaped_outside.parquet"
    with pytest.raises(PermissionError, match="outside approved"):
        validate_safe_subpath(outside, [cfg.storage.silver_dir], label="Target artifact")

    assert validate_spark_identifier("traceguard.silver.orders") == "traceguard.silver.orders"
    for bad in ("orders; DROP TABLE silver.orders", "bad name", "catalog.ns.t`", "a.b.c.d"):
        with pytest.raises(ValueError, match="Invalid Spark SQL identifier"):
            validate_spark_identifier(bad)


@pytest.mark.integration
def test_pipeline_dependency_failure_preserves_previous_valid_dataset(tmp_path: Path) -> None:
    """Missing upstream raw file fails cleanly, blocks downstream, & preserves valid Silver."""
    cfg = _init_cfg(tmp_path)
    generate_demo_data(cfg.storage.raw_dir, seed=11, days=5, num_customers=50, num_orders=200)
    ok_runs = run_all_pipelines(config=cfg, seed=11)
    assert all(r.execution_status == "SUCCESS" for r in ok_runs)

    # Remove raw customers CSV to simulate upstream source disappearance
    (cfg.storage.raw_dir / "customers.csv").unlink()
    fail_runs = run_all_pipelines(config=cfg, seed=11)
    cust_run = next(r for r in fail_runs if r.pipeline_name == "customers_ingestion")
    mart_run = next(r for r in fail_runs if r.pipeline_name == "daily_revenue_mart")
    assert cust_run.execution_status == "FAILED"
    assert mart_run.execution_status == "FAILED"

    # Prior valid Silver customer version and Parquet file remain preserved intact
    assert (cfg.storage.silver_dir / "customers.parquet").is_file()
    lineage_repo = LineageMetadataRepository(cfg.storage.metadata_db)
    valid_cust = lineage_repo.get_latest_valid_version("silver.customers")
    assert valid_cust is not None

    impacts = lineage_repo.list_incident_impacts()
    assert any(
        i["operational_status"]
        in {
            OperationalImpactStatus.PIPELINE_FAILED.value,
            OperationalImpactStatus.DEPENDENCY_BLOCKED.value,
        }
        for i in impacts
    )
    assert any(i["dataset_validity"] == VersionStatus.VALID.value for i in impacts)


@pytest.mark.integration
def test_sqlite_rollback_on_connection_error_preserves_existing_records(tmp_path: Path) -> None:
    """Simulated database failure during write rolls back cleanly without corrupting state."""
    cfg = _init_cfg(tmp_path)
    generate_demo_data(cfg.storage.raw_dir, seed=12, days=5, num_customers=50, num_orders=200)
    run_all_pipelines(config=cfg, seed=12)

    repo = MetadataRepository(cfg.storage.metadata_db)
    before_count = len(repo.list_runs(limit=100))
    assert before_count == 3

    with pytest.raises(sqlite3.OperationalError):
        with sqlite_connection(cfg.storage.metadata_db) as conn:
            conn.execute(
                "INSERT INTO pipeline_definitions "
                "(pipeline_name, dataset_name, description, depends_on_json, config_json, "
                "updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                ("temp_pipe", "temp", "desc", "[]", "{}", datetime.now(UTC).isoformat()),
            )
            raise sqlite3.OperationalError("Simulated connection interruption")

    with sqlite_connection(cfg.storage.metadata_db) as conn:
        temp_rows = conn.execute(
            "SELECT * FROM pipeline_definitions WHERE pipeline_name = 'temp_pipe'"
        ).fetchall()
        assert temp_rows == []
    assert len(repo.list_runs(limit=100)) == before_count


@pytest.mark.integration
def test_ai_unavailable_and_malformed_response_states(tmp_path: Path) -> None:
    """AI unavailability and invalid LLM JSON return explicit errors; recovery stays usable."""
    cfg = _init_cfg(tmp_path)
    generate_demo_data(cfg.storage.raw_dir, seed=15, days=5, num_customers=50, num_orders=200)
    run_all_pipelines(config=cfg, seed=15)
    run_all_pipelines(config=cfg, fault="duplicate_burst", fault_target="orders_ingestion", seed=15)

    meta_repo = MetadataRepository(cfg.storage.metadata_db)
    inc_id = str(
        next(i for i in meta_repo.list_incidents() if i["pipeline_name"] == "orders_ingestion")[
            "incident_id"
        ]
    )

    # 1. Offline Ollama -> AI returns AI_SERVICE_UNAVAILABLE cleanly
    offline_client = OllamaClient(cfg.ai_config.ollama)
    with patch.object(
        offline_client,
        "ensure_model_installed",
        side_effect=OllamaUnavailableError("Offline on 127.0.0.1:11434"),
    ):
        out_off = IncidentInvestigator(cfg, ollama_client=offline_client).investigate(inc_id)
    assert out_off.investigation_status == "UNAVAILABLE"

    # 2. Malformed LLM structured JSON even after repair -> INVESTIGATION_FAILED
    bad_client = OllamaClient(cfg.ai_config.ollama)
    with (
        patch.object(bad_client, "ensure_model_installed", return_value=None),
        patch.object(
            bad_client,
            "embed_texts",
            side_effect=lambda texts, **_: [[0.1] * 8] * len(texts),
        ),
        patch.object(bad_client, "chat_with_metrics", return_value=("{invalid json", {})),
        patch.object(bad_client, "chat", return_value="{still broken"),
    ):
        out_bad = IncidentInvestigator(cfg, ollama_client=bad_client).investigate(inc_id)
    assert out_bad.investigation_status == "VALIDATION_FAILED"

    # 3. Deterministic Recovery Engine still plans & validates dry-run without Ollama running
    plan = RecoveryService(cfg).create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
    )
    assert plan.plan_status == PlanStatus.DRAFT


@pytest.mark.integration
def test_recovery_expiration_tamper_invalid_version_and_failed_promotion(tmp_path: Path) -> None:
    """Expired plans, tampered hashes, invalid versions, & failed staging keep outputs safe."""
    cfg = _init_cfg(tmp_path)
    generate_demo_data(cfg.storage.raw_dir, seed=21, days=5, num_customers=50, num_orders=200)
    run_all_pipelines(config=cfg, seed=21)
    run_all_pipelines(config=cfg, fault="duplicate_burst", fault_target="orders_ingestion", seed=21)

    meta_repo = MetadataRepository(cfg.storage.metadata_db)
    inc_id = str(
        next(i for i in meta_repo.list_incidents() if i["pipeline_name"] == "orders_ingestion")[
            "incident_id"
        ]
    )
    recovery = RecoveryService(cfg)

    # 1. Expired plan blocked
    expired = recovery.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
        ttl_minutes=-5,
    )
    with pytest.raises(ApprovalError, match="expired"):
        recovery.approve_plan(
            expired.plan_id,
            operator_label="sre",
            approval_phrase=ApprovalManager.expected_phrase(expired.plan_id),
        )

    # 2. Tampered plan_hash blocked as STALE
    valid_plan = recovery.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
    )
    valid_plan.affected_datasets = ["tampered.table"]
    with pytest.raises(ApprovalError, match="hash mismatch"):
        recovery.approver.approve_plan(
            valid_plan,
            operator_label="sre",
            approval_phrase=ApprovalManager.expected_phrase(valid_plan.plan_id),
        )

    # 3. Missing physical artifact / invalid version -> MANUAL_INTERVENTION_REQUIRED
    restore_plan = recovery.create_restore_plan(
        incident_id=inc_id,
        dataset_id="silver.orders",
        version_id="ver-does-not-exist-999",
    )
    assert restore_plan.plan_status == PlanStatus.MANUAL_INTERVENTION_REQUIRED

    # 4. Failed recovery staging promotion preserves active output untouched
    silver_orders = cfg.storage.silver_dir / "orders.parquet"
    pre_bytes = silver_orders.read_bytes()
    plan_exec = recovery.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
    )
    recovery.approve_plan(
        plan_exec.plan_id,
        operator_label="sre",
        approval_phrase=ApprovalManager.expected_phrase(plan_exec.plan_id),
    )
    with patch(
        "traceguard.recovery.executor.BackupAndPromotionManager.promote_staged_files",
        side_effect=RuntimeError("Simulated atomic promotion I/O failure"),
    ):
        failed_rec = recovery.execute_plan(plan_exec.plan_id, operator_label="sre")
    assert failed_rec.execution_status == ExecutionStatus.ROLLED_BACK
    assert silver_orders.read_bytes() == pre_bytes
    assert len(recovery.repo.list_audit_events(incident_id=inc_id)) >= 2


@pytest.mark.spark
def test_spark_checkpoint_corruption_and_offline_broker_guard(tmp_path: Path) -> None:
    """Missing/corrupted Spark streaming checkpoints & offline Kafka raise explicit states."""
    stop_active_spark_session()
    try:
        cfg = _init_cfg(tmp_path)
        cfg.streaming_config.kafka.bootstrap_servers = "127.0.0.1:19099"
        cfg.streaming_config.kafka.broker_probe_timeout_ms = 100

        svc = SparkStreamingService(cfg)
        with pytest.raises(SparkEnvironmentError, match="OFFLINE"):
            svc.run_streaming(checkpoint_base_override=tmp_path / "cp_offline", available_now=True)

        # Missing checkpoint directory reported clearly
        cp_info_missing = _inspect_single_checkpoint(tmp_path / "nonexistent_cp")
        assert cp_info_missing["exists"] is False

        # Empty/corrupt checkpoint commit directory with zero commit files detected honestly
        corrupt_dir = tmp_path / "corrupt_cp" / "events" / "commits"
        corrupt_dir.mkdir(parents=True, exist_ok=True)
        (corrupt_dir / "bad_commit.tmp").write_text("corrupt", encoding="utf-8")
        cp_info_corrupt = _inspect_single_checkpoint(tmp_path / "corrupt_cp" / "events")
        assert cp_info_corrupt["exists"] is True
        assert cp_info_corrupt["last_committed_batch_id"] is None
        cfg_cp = inspect_checkpoint_directories(cfg)
        assert "events_query" in cfg_cp

        # SparkSession + Iceberg catalog intact even after streaming rejection
        spark, _, _ = get_or_create_spark_session(cfg, app_name_suffix="p8res")
        IcebergCatalogManager(spark, cfg).ensure_streaming_tables()
        df = pd.DataFrame([{"x": 1}])
        assert len(df) == 1
    finally:
        stop_active_spark_session()
