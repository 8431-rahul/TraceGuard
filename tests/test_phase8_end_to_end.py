"""Phase 8D — End-to-End cross-phase lifecycle integration tests."""

from __future__ import annotations

import shutil
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest

from traceguard.ai.evaluation import OfflineDeterministicOllamaClient
from traceguard.ai.investigator import IncidentInvestigator
from traceguard.ai.ollama_client import OllamaClient
from traceguard.config.loader import TraceGuardConfig, load_config
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.lineage.models import VersionStatus
from traceguard.metadata.database import initialize_database, sqlite_connection
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.repository import MetadataRepository
from traceguard.pipelines.runner import run_all_pipelines
from traceguard.recovery.approval import ApprovalManager
from traceguard.recovery.models import ExecutionStatus, ReconciliationStatus, RecoveryAction
from traceguard.recovery.restore import BackupAndPromotionManager
from traceguard.recovery.service import RecoveryService
from traceguard.spark_engine.iceberg_catalog import IcebergCatalogManager
from traceguard.spark_engine.session import get_or_create_spark_session, stop_active_spark_session
from traceguard.spark_engine.streaming_service import SparkStreamingService
from traceguard.streaming.models import EventType, TraceGuardEvent
from traceguard.streaming.outbox import StreamingMetadataRepository
from traceguard.streaming.schema_registry import resolve_topic_and_key
from traceguard.streaming.service import StreamingService, emit_traceguard_event
from traceguard.streaming.topics import TopicAdminService, is_broker_reachable

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _init_isolated_cfg(tmp_path: Path) -> TraceGuardConfig:
    shutil.copytree(PROJECT_ROOT / "config", tmp_path / "config")
    cfg = load_config(tmp_path)
    cfg.storage.ensure_directories()
    initialize_database(cfg.storage.metadata_db)
    cfg.quality_config.datasets["customers"].record_count.warning_min = 60
    cfg.quality_config.datasets["customers"].record_count.fail_min = 40
    cfg.quality_config.datasets["orders"].record_count.warning_min = 250
    cfg.quality_config.datasets["orders"].record_count.fail_min = 150
    cfg.quality_config.datasets["daily_revenue"].record_count.warning_min = 1
    cfg.quality_config.datasets["daily_revenue"].record_count.fail_min = 1
    return cfg


def _run_batch_fault_rag_and_recovery(
    cfg: TraceGuardConfig,
    *,
    use_live_ollama: bool = False,
) -> dict[str, object]:
    """Execute Phases 1, 3, 4/4.1, and 5 cleanly with honest live-vs-mocked AI tracking."""
    # 1. Generate synthetic data + initial healthy batch pipelines
    gen = generate_demo_data(cfg.storage.raw_dir, seed=77, days=7, num_customers=80, num_orders=400)
    assert gen.customers_count == 80 and gen.orders_count == 400

    baseline_runs = run_all_pipelines(config=cfg, seed=77)
    assert len(baseline_runs) == 3
    assert all(r.execution_status == "SUCCESS" for r in baseline_runs)

    # Archive clean baseline Silver snapshot so rollback/lineage has prior valid ref
    recovery = RecoveryService(cfg)
    lineage_repo = LineageMetadataRepository(cfg.storage.metadata_db)
    orders_valid = lineage_repo.get_latest_valid_version("silver.orders")
    assert orders_valid is not None
    orders_ver_before = str(orders_valid["dataset_version_id"])
    BackupAndPromotionManager(cfg).archive_valid_version_snapshot(
        execution_id=None,
        dataset_id="silver.orders",
        version_id=orders_ver_before,
        file_path=cfg.storage.silver_dir / "orders.parquet",
    )

    # 2. Inject controlled duplicate_burst fault -> triggers incident + lineage impact
    fault_runs = run_all_pipelines(
        config=cfg,
        fault="duplicate_burst",
        fault_target="orders_ingestion",
        seed=77,
    )
    orders_fault = next(r for r in fault_runs if r.pipeline_name == "orders_ingestion")
    assert orders_fault.execution_status in {"WARNING", "FAILED"}

    meta_repo = MetadataRepository(cfg.storage.metadata_db)
    orders_inc = next(
        i for i in meta_repo.list_incidents() if i["pipeline_name"] == "orders_ingestion"
    )
    inc_id = str(orders_inc["incident_id"])

    impacts = lineage_repo.list_incident_impacts(incident_id=inc_id)
    assert len(impacts) >= 1
    assert any(imp["impact_classification"] != "UNKNOWN_IMPACT" for imp in impacts)

    # 3. AI investigation: avoid running Spark JVM and live Qwen3 4B concurrently on 16 GB RAM;
    #    default to deterministic offline AI inside Spark E2E & explicitly label ai_mode.
    ai_mode = "MOCKED_OFFLINE_DETERMINISTIC"
    ollama_client: OllamaClient = OfflineDeterministicOllamaClient(cfg.ai_config.ollama)
    if use_live_ollama:
        live_client = OllamaClient(cfg.ai_config.ollama)
        st = live_client.check_status()
        if st.available and st.llm_installed and st.embedding_installed:
            ollama_client = live_client
            ai_mode = "LIVE_OLLAMA"

    inv = IncidentInvestigator(cfg, ollama_client=ollama_client)
    ai_outcome = inv.investigate(inc_id)
    assert ai_outcome.investigation_status == "COMPLETED"
    assert ai_outcome.report is not None and ai_outcome.report.incident_id == inc_id

    # 4. Deterministic Recovery: Plan -> Dry Run -> Explicit Approval -> Execute -> Reconcile
    plan = recovery.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        affected_pipeline="orders_ingestion",
        target_dataset_id="silver.orders",
        operator_label="phase8_sre",
    )
    dry_run = recovery.run_dry_run(plan.plan_id, operator_label="phase8_sre")
    assert dry_run.mode == "DRY_RUN_ONLY"
    assert len(dry_run.failed_preconditions) == 0

    approval = recovery.approve_plan(
        plan.plan_id,
        operator_label="phase8_sre",
        approval_phrase=ApprovalManager.expected_phrase(plan.plan_id),
    )
    assert approval.plan_hash == plan.plan_hash

    exec_rec = recovery.execute_plan(plan.plan_id, operator_label="phase8_sre")
    assert exec_rec.execution_status == ExecutionStatus.COMPLETED
    assert exec_rec.reconciliation_status == ReconciliationStatus.VALIDATED.value

    # 5. Verify dataset version advancement, audit trail, & final VALID state
    orders_valid_after = lineage_repo.get_latest_valid_version("silver.orders")
    assert orders_valid_after is not None
    assert orders_valid_after["version_status"] == VersionStatus.VALID.value
    assert orders_valid_after["dataset_version_id"] != orders_ver_before

    audit_events = recovery.repo.list_audit_events(incident_id=inc_id)
    audit_types = {a["event_type"] for a in audit_events}
    expected_audit = {"PLAN_CREATED", "DRY_RUN_EXECUTED", "PLAN_APPROVED", "EXECUTION_COMPLETED"}
    assert expected_audit <= audit_types

    return {
        "incident_id": inc_id,
        "ai_mode": ai_mode,
        "plan_id": plan.plan_id,
        "execution_id": exec_rec.execution_id,
        "orders_version_before": orders_ver_before,
        "orders_version_after": str(orders_valid_after["dataset_version_id"]),
    }


@pytest.mark.end_to_end
@pytest.mark.spark
def test_phase8_end_to_end_offline_spark_iceberg_ai_recovery(tmp_path: Path) -> None:
    """Offline CI E2E: Batch -> Fault -> Outbox -> Spark+Iceberg -> Mocked/Live AI -> Recovery."""
    stop_active_spark_session()
    try:
        cfg = _init_isolated_cfg(tmp_path)
        lifecycle = _run_batch_fault_rag_and_recovery(cfg)

        # Emit an operational recovery event into SQLite outbox cleanly even if broker offline
        with sqlite_connection(cfg.storage.metadata_db) as conn:
            emit_traceguard_event(
                cfg,
                event_type=EventType.RECOVERY_EXECUTION_COMPLETED,
                event_source="traceguard.phase8.e2e",
                correlation_id="corr-phase8-e2e-offline",
                payload={
                    "execution_id": lifecycle["execution_id"],
                    "plan_id": lifecycle["plan_id"],
                    "reconciliation_status": "VALIDATED",
                },
                pipeline_name="orders_ingestion",
                incident_id=str(lifecycle["incident_id"]),
                traceguard_run_id="run-phase8-e2e-offline",
                conn=conn,
            )
        outbox_rows = StreamingMetadataRepository(cfg.storage.metadata_db).list_outbox(limit=20)
        assert len(outbox_rows) >= 1

        # Verify Spark + Iceberg streaming ingestion from parsed microbatch payloads into Iceberg
        spark, _, _ = get_or_create_spark_session(cfg, app_name_suffix="p8e2e")
        IcebergCatalogManager(spark, cfg).ensure_streaming_tables()
        svc = SparkStreamingService(cfg)
        st_cfg = cfg.spark_config.streaming
        srun_id = svc.repo.start_run(
            query_name=st_cfg.query_name_events,
            consumer_group_id=st_cfg.consumer_group_id,
            topics=["traceguard.recovery-events"],
            starting_offsets="earliest",
            checkpoint_path=str(tmp_path / "cp_off"),
        )
        ev = TraceGuardEvent(
            event_id=str(uuid.uuid4()),
            event_type=EventType.RECOVERY_EXECUTION_COMPLETED,
            event_timestamp=datetime.now(UTC).isoformat(),
            event_source="traceguard.phase8.e2e",
            traceguard_run_id="run-phase8-e2e-offline",
            pipeline_name="orders_ingestion",
            incident_id=str(lifecycle["incident_id"]),
            dataset_id="silver.orders",
            correlation_id="corr-phase8-e2e-spark",
            payload={
                "execution_id": lifecycle["execution_id"],
                "plan_id": lifecycle["plan_id"],
                "reconciliation_status": "VALIDATED",
            },
        )
        topic, _ = resolve_topic_and_key(ev, cfg)
        mb_res = svc.process_raw_microbatch(
            spark,
            [
                {
                    "topic": topic,
                    "partition": 0,
                    "offset": 1,
                    "timestamp": datetime.now(UTC),
                    "value": ev.model_dump_json().encode("utf-8"),
                }
            ],
            batch_id=1,
            stream_run_id=srun_id,
            topics=[topic],
            consumer_group_id=st_cfg.consumer_group_id,
            query_name=st_cfg.query_name_events,
            checkpoint_path=str(tmp_path / "cp_off"),
            state={
                "accepted_events": 0,
                "rejected_events": 0,
                "duplicate_events": 0,
                "late_events": 0,
                "micro_batches": 0,
                "max_event_ts": None,
            },
        )
        assert mb_res["accepted_inserted"] == 1
        cat = cfg.spark_config.iceberg.catalog_name
        cnt = int(
            spark.sql(
                f"SELECT COUNT(*) c FROM {cat}.{st_cfg.operational_events_table} "
                f"WHERE event_id = '{ev.event_id}'"
            ).collect()[0]["c"]
        )
        assert cnt == 1
    finally:
        stop_active_spark_session()


@pytest.mark.end_to_end
@pytest.mark.spark
@pytest.mark.kafka_live
def test_phase8_end_to_end_live_kafka_spark_streaming_and_recovery(tmp_path: Path) -> None:
    """Live broker E2E: Batch -> Live Kafka -> Spark Structured Streaming -> Iceberg -> Recovery."""
    stop_active_spark_session()
    try:
        cfg = _init_isolated_cfg(tmp_path)
        if not is_broker_reachable(cfg):
            pytest.skip("Optional live Kafka KRaft broker offline at 127.0.0.1:9092.")

        TopicAdminService(cfg).init_topics()
        # Capture pre-test high-watermarks via StreamingService's live path
        lifecycle = _run_batch_fault_rag_and_recovery(cfg)

        # Dispatch outbox events accumulated during batch + recovery lifecycle to live Kafka
        stream_svc = StreamingService(cfg)
        disp = stream_svc.dispatcher.dispatch_pending()
        assert disp.failed == 0
        assert disp.published >= 1

        # Consume live events into isolated tmp Iceberg tables via Spark Structured Streaming
        spark_stream = SparkStreamingService(cfg)
        res = spark_stream.run_live_integration_test(
            events=20,
            checkpoint_dir=tmp_path / "live_e2e_cp",
            stop_after=False,
        )
        assert res["published_valid_total"] == 33
        assert res["missing_published_event_ids"] == []
        assert res["zero_duplicates_verified"] is True
        assert str(lifecycle["orders_version_after"]) != str(lifecycle["orders_version_before"])
    finally:
        stop_active_spark_session()
