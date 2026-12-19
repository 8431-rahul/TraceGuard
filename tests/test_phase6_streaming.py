"""Comprehensive Phase 6 tests: Kafka KRaft streaming, outbox, DLQ, windows, & archive."""

from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError
from streamlit.testing.v1 import AppTest
from typer.testing import CliRunner

from traceguard.cli import app
from traceguard.config.loader import TraceGuardConfig, load_config
from traceguard.config.models import KafkaBrokerSettings
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.metadata.database import initialize_database, sqlite_connection
from traceguard.metadata.repository import MetadataRepository
from traceguard.monitoring.logger import get_logger
from traceguard.monitoring.tracker import PipelineMonitor
from traceguard.pipelines.runner import run_all_pipelines
from traceguard.recovery.models import RecoveryAction
from traceguard.recovery.service import RecoveryService
from traceguard.streaming.consumer import TraceGuardKafkaConsumer
from traceguard.streaming.dispatcher import OutboxDispatcher
from traceguard.streaming.models import EventType, OutboxStatus, TraceGuardEvent
from traceguard.streaming.outbox import StreamingMetadataRepository
from traceguard.streaming.processor import StreamProcessor
from traceguard.streaming.producer import TraceGuardKafkaProducer
from traceguard.streaming.schema_registry import (
    SchemaValidationError,
    resolve_topic_and_key,
    supported_schema_manifest,
    validate_event_schema,
)
from traceguard.streaming.service import StreamingService
from traceguard.streaming.topics import is_broker_reachable

runner = CliRunner()


# ---------------------------------------------------------------------------
# MOCK KAFKA CLIENT PRIMITIVES (no running Docker/Kafka needed for unit tests)
# ---------------------------------------------------------------------------
class _FakeKafkaMessage:
    def __init__(
        self,
        *,
        topic: str,
        value: bytes | str,
        partition: int = 0,
        offset: int = 0,
        error: Any = None,
    ) -> None:
        self._topic = topic
        self._value = value.encode("utf-8") if isinstance(value, str) else value
        self._partition = partition
        self._offset = offset
        self._error = error

    def topic(self) -> str:
        return self._topic

    def value(self) -> bytes:
        return self._value

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def error(self) -> Any:
        return self._error


class _FakeKafkaProducer:
    def __init__(self, *, fail_first_n: int = 0, permanent_fail: bool = False) -> None:
        self.fail_first_n = fail_first_n
        self.permanent_fail = permanent_fail
        self.calls: list[dict[str, Any]] = []
        self._callbacks: list[tuple[Any, Any]] = []

    def produce(
        self,
        *,
        topic: str,
        key: bytes,
        value: bytes,
        headers: dict[str, bytes] | None = None,
        on_delivery: Any = None,
    ) -> None:
        attempt = len(self.calls) + 1
        self.calls.append(
            {
                "topic": topic,
                "key": key,
                "value": value,
                "headers": headers or {},
                "attempt": attempt,
            }
        )
        err = None
        if self.permanent_fail or attempt <= self.fail_first_n:
            err = f"Simulated transient broker outage on attempt {attempt}"
        if on_delivery is not None:
            self._callbacks.append((on_delivery, err))

    def flush(self, timeout: float = 5.0) -> int:
        _ = timeout
        while self._callbacks:
            cb, err = self._callbacks.pop(0)
            cb(err, None)
        return 0


class _FakeKafkaConsumer:
    def __init__(self, messages: list[_FakeKafkaMessage]) -> None:
        self._queue = list(messages)
        self.subscribed_topics: list[str] = []
        self.committed_offsets: list[Any] = []
        self.closed = False

    def subscribe(self, topics: list[str]) -> None:
        self.subscribed_topics = list(topics)

    def poll(self, timeout: float = 1.0) -> _FakeKafkaMessage | None:
        _ = timeout
        if self._queue:
            return self._queue.pop(0)
        return None

    def commit(self, *, offsets: list[Any], asynchronous: bool = False) -> None:
        _ = asynchronous
        self.committed_offsets.extend(offsets)

    def assignment(self) -> list[Any]:
        return []

    def close(self) -> None:
        self.closed = True


def _sample_payload_for(etype: EventType) -> dict[str, Any]:
    mapping: dict[EventType, dict[str, Any]] = {
        EventType.PIPELINE_RUN_STARTED: {"pipeline_name": "orders_ingestion"},
        EventType.PIPELINE_RUN_COMPLETED: {
            "execution_status": "SUCCESS",
            "records_read": 200,
            "records_written": 195,
        },
        EventType.PIPELINE_RUN_FAILED: {"error_message": "Null spike check failed"},
        EventType.QUALITY_CHECK_COMPLETED: {"dataset_name": "orders", "overall_status": "PASS"},
        EventType.QUALITY_CHECK_FAILED: {
            "dataset_name": "orders",
            "failed_checks": ["null_percentage"],
        },
        EventType.ANOMALY_DETECTED: {
            "anomaly_id": "anom-1",
            "detector_name": "isolation_forest",
            "severity": "HIGH",
        },
        EventType.INCIDENT_CREATED: {
            "incident_id": "inc-1",
            "incident_type": "NULL_SPIKE",
            "severity": "HIGH",
        },
        EventType.DATASET_VERSION_CREATED: {
            "dataset_id": "silver.orders",
            "dataset_version_id": "ver-1",
            "version_status": "VALID",
        },
        EventType.RECOVERY_PLAN_APPROVED: {
            "plan_id": "rplan-1",
            "plan_hash": "abc123",
            "recovery_action": "REPLAY_FROM_RAW",
        },
        EventType.RECOVERY_EXECUTION_STARTED: {
            "execution_id": "rexec-1",
            "plan_id": "rplan-1",
            "action_type": "REPLAY_FROM_RAW",
        },
        EventType.RECOVERY_EXECUTION_COMPLETED: {
            "execution_id": "rexec-1",
            "plan_id": "rplan-1",
            "reconciliation_status": "PASSED",
        },
        EventType.RECOVERY_EXECUTION_FAILED: {
            "execution_id": "rexec-1",
            "plan_id": "rplan-1",
        },
    }
    return mapping[etype]


# ---------------------------------------------------------------------------
# 1-4: TAXONOMY, SCHEMA REGISTRY, PII EXCLUSION, LOCALHOST BINDING, & TOPICS
# ---------------------------------------------------------------------------
def test_event_taxonomy_and_pii_rejection(isolated_workspace: TraceGuardConfig) -> None:
    manifest = supported_schema_manifest()
    assert len(manifest) == 12

    now_iso = datetime.now(UTC).isoformat()
    for etype in EventType:
        ev = TraceGuardEvent(
            event_type=etype,
            event_timestamp=now_iso,
            event_source="tests.phase6",
            traceguard_run_id="run-123",
            pipeline_name="orders_ingestion",
            incident_id="inc-1",
            dataset_id="silver.orders",
            correlation_id="corr-1",
            payload=_sample_payload_for(etype),
        )
        validated = validate_event_schema(ev)
        assert validated.event_version == "1.0"
        topic, key = resolve_topic_and_key(validated, isolated_workspace)
        assert topic.startswith("traceguard.")
        assert key

    # PII fields must be rejected strictly at construction and schema validation
    with pytest.raises(ValidationError):
        TraceGuardEvent(
            event_type=EventType.PIPELINE_RUN_STARTED,
            event_timestamp=now_iso,
            event_source="tests.phase6",
            correlation_id="corr-pii",
            payload={"pipeline_name": "customers_ingestion", "email": "alice@example.com"},
        )

    # Missing required payload fields must fail schema validation
    with pytest.raises(SchemaValidationError):
        validate_event_schema(
            {
                "event_id": str(uuid.uuid4()),
                "event_type": "PIPELINE_RUN_COMPLETED",
                "event_version": "1.0",
                "event_timestamp": now_iso,
                "event_source": "tests.phase6",
                "correlation_id": "corr-missing",
                "payload": {"execution_status": "SUCCESS"},
            }
        )


def test_localhost_only_broker_guard() -> None:
    with pytest.raises(ValueError, match="localhost"):
        KafkaBrokerSettings(bootstrap_servers="kafka.prod-cloud.example.com:9092")

    local_ok = KafkaBrokerSettings(bootstrap_servers="127.0.0.1:9092")
    assert local_ok.bootstrap_servers == "127.0.0.1:9092"


# ---------------------------------------------------------------------------
# 5-8: PRODUCER RETRY IDENTITY, OUTBOX OUTAGE RESILIENCE, & NON-BLOCKING RUNS
# ---------------------------------------------------------------------------
def test_producer_retry_preserves_event_id_and_dispatches_outbox(
    isolated_workspace: TraceGuardConfig,
) -> None:
    cfg = isolated_workspace
    svc = StreamingService(cfg)
    ob_id = svc.emit_event(
        event_type=EventType.PIPELINE_RUN_COMPLETED,
        event_source="tests.phase6",
        traceguard_run_id="run-outbox-1",
        pipeline_name="orders_ingestion",
        payload=_sample_payload_for(EventType.PIPELINE_RUN_COMPLETED),
    )
    rows_pending = svc.repo.list_outbox(status=OutboxStatus.PENDING)
    assert len(rows_pending) == 1
    original_event_id = rows_pending[0]["event_id"]
    assert rows_pending[0]["outbox_id"] == ob_id

    # Broker offline keeps row cleanly PENDING even if local Docker Kafka happens to be up
    with (
        patch("traceguard.streaming.dispatcher.is_broker_reachable", return_value=False),
        patch("traceguard.streaming.producer.is_broker_reachable", return_value=False),
    ):
        offline_disp = OutboxDispatcher(cfg, repo=svc.repo)
        off_metrics = offline_disp.dispatch_pending()
        assert not off_metrics.broker_available
        assert svc.repo.get_outbox_summary()["pending"] == 1

    # Mock producer failing attempt 1 then succeeding on attempt 2 must preserve exact event_id
    flaky_fake = _FakeKafkaProducer(fail_first_n=1)
    producer = TraceGuardKafkaProducer(cfg, kafka_producer=flaky_fake)
    dispatcher = OutboxDispatcher(cfg, repo=svc.repo, producer=producer)
    metrics = dispatcher.dispatch_pending()

    assert metrics.attempted == 1
    assert metrics.published == 1
    assert metrics.failed == 0
    assert metrics.retried == 1
    assert len(flaky_fake.calls) == 2
    assert flaky_fake.calls[0]["headers"]["event_id"] == original_event_id.encode("utf-8")
    assert flaky_fake.calls[1]["headers"]["event_id"] == original_event_id.encode("utf-8")
    assert svc.repo.get_outbox_summary()["published"] == 1

    # Exhausted producer retries persist FAILED status cleanly without losing event row
    ob_id_fail = svc.emit_event(
        event_type=EventType.PIPELINE_RUN_FAILED,
        event_source="tests.phase6",
        traceguard_run_id="run-outbox-2",
        pipeline_name="orders_ingestion",
        payload=_sample_payload_for(EventType.PIPELINE_RUN_FAILED),
    )
    dead_fake = _FakeKafkaProducer(permanent_fail=True)
    dead_disp = OutboxDispatcher(
        cfg, repo=svc.repo, producer=TraceGuardKafkaProducer(cfg, kafka_producer=dead_fake)
    )
    fail_metrics = dead_disp.dispatch_pending()
    assert fail_metrics.failed == 1
    failed_rows = svc.repo.list_outbox(status=OutboxStatus.FAILED)
    assert any(r["outbox_id"] == ob_id_fail for r in failed_rows)


def test_phase1_pipelines_and_recovery_emit_outbox_non_blocking_when_kafka_offline(
    isolated_workspace: TraceGuardConfig,
) -> None:
    cfg = isolated_workspace
    cfg.quality_config.datasets["customers"].record_count.warning_min = 40
    cfg.quality_config.datasets["customers"].record_count.fail_min = 30
    cfg.quality_config.datasets["orders"].record_count.warning_min = 180
    cfg.quality_config.datasets["orders"].record_count.fail_min = 150
    cfg.quality_config.datasets["daily_revenue"].record_count.warning_min = 1
    cfg.quality_config.datasets["daily_revenue"].record_count.fail_min = 1

    generate_demo_data(cfg.storage.raw_dir, seed=42, days=7, num_customers=50, num_orders=200)
    # Must succeed rapidly even with Kafka offline
    runs = run_all_pipelines(config=cfg)
    assert all(r.execution_status == "SUCCESS" for r in runs)

    # Trigger a fault and recover to confirm Phase 5 recovery events enqueue cleanly
    run_all_pipelines(config=cfg, fault="duplicate_burst", fault_target="orders_ingestion")
    incidents = MetadataRepository(cfg.storage.metadata_db).list_incidents(limit=10)
    assert incidents
    inc_id = incidents[0]["incident_id"]

    rec_svc = RecoveryService(cfg)
    plan = rec_svc.create_plan(
        incident_id=inc_id,
        action=RecoveryAction.REPLAY_FROM_RAW,
        operator_label="phase6_test",
    )
    rec_svc.approve_plan(
        plan.plan_id,
        operator_label="phase6_test",
        approval_phrase=f"APPROVE PLAN {plan.plan_id}",
    )
    rec_exec = rec_svc.execute_plan(plan.plan_id, operator_label="phase6_test")
    assert rec_exec.execution_status.value == "COMPLETED"

    outbox_rows = StreamingMetadataRepository(cfg.storage.metadata_db).list_outbox(limit=200)
    emitted_types = {r["event_type"] for r in outbox_rows}
    assert "PIPELINE_RUN_STARTED" in emitted_types
    assert "PIPELINE_RUN_COMPLETED" in emitted_types
    assert "PIPELINE_RUN_FAILED" in emitted_types
    assert "QUALITY_CHECK_COMPLETED" in emitted_types
    assert "QUALITY_CHECK_FAILED" in emitted_types
    assert "INCIDENT_CREATED" in emitted_types
    assert "DATASET_VERSION_CREATED" in emitted_types
    assert "RECOVERY_PLAN_APPROVED" in emitted_types
    assert "RECOVERY_EXECUTION_STARTED" in emitted_types
    assert "RECOVERY_EXECUTION_COMPLETED" in emitted_types


# ---------------------------------------------------------------------------
# 9-14: IDEMPOTENT CONSUMER, CRASH-BEFORE-COMMIT REDELIVERY, DLQ, WINDOWS
# ---------------------------------------------------------------------------
def test_consumer_idempotency_manual_commits_and_dlq_routing(
    isolated_workspace: TraceGuardConfig,
) -> None:
    cfg = isolated_workspace
    now_iso = datetime.now(UTC).isoformat()
    ev = TraceGuardEvent(
        event_type=EventType.PIPELINE_RUN_COMPLETED,
        event_timestamp=now_iso,
        event_source="tests.phase6",
        pipeline_name="orders_ingestion",
        traceguard_run_id="run-cons-1",
        correlation_id="corr-cons-1",
        payload=_sample_payload_for(EventType.PIPELINE_RUN_COMPLETED),
    )
    valid_json = ev.model_dump_json()

    # Redelivery of the exact same event_id (simulating crash-before-commit replay) + poison JSON
    poison_msg = "{not valid json"
    pii_msg = json.dumps(
        {
            "event_id": str(uuid.uuid4()),
            "event_type": "PIPELINE_RUN_STARTED",
            "event_version": "1.0",
            "event_timestamp": now_iso,
            "event_source": "tests.phase6",
            "correlation_id": "corr-pii",
            "payload": {"pipeline_name": "orders_ingestion", "email": "leak@example.com"},
        }
    )

    fake_cons = _FakeKafkaConsumer(
        [
            _FakeKafkaMessage(topic="traceguard.pipeline-events", value=valid_json, offset=10),
            _FakeKafkaMessage(topic="traceguard.pipeline-events", value=valid_json, offset=11),
            _FakeKafkaMessage(topic="traceguard.pipeline-events", value=poison_msg, offset=12),
            _FakeKafkaMessage(topic="traceguard.pipeline-events", value=pii_msg, offset=13),
        ]
    )
    consumer = TraceGuardKafkaConsumer(cfg, kafka_consumer=fake_cons)
    res = consumer.consume_batch(group_id="test-group-1", max_messages=10)

    assert res.status == "COMPLETED"
    assert res.processed_count == 1
    assert res.duplicate_count == 1
    assert res.dlq_routed_count == 2
    assert len(fake_cons.committed_offsets) == 4
    assert fake_cons.closed

    repo = StreamingMetadataRepository(cfg.storage.metadata_db)
    dlq_entries = repo.list_dlq_entries()
    assert len(dlq_entries) == 2

    # Replay validation must reject permanent malformed & PII-violating DLQ rows
    svc = StreamingService(cfg)
    for dlq_row in dlq_entries:
        with pytest.raises((ValueError, json.JSONDecodeError)):
            svc.replay_dlq_entry(dlq_row["dlq_id"])

    # Window counters must count the unique delivery ONCE while tracking 1 duplicate & 2 DLQs
    w1m = repo.list_window_metrics(window_size_minutes=1)
    all_w = [w for w in w1m if w["pipeline_name"] == "ALL"]
    assert all_w
    assert all_w[0]["total_events"] == 1
    assert all_w[0]["pipeline_completed_count"] == 1
    assert all_w[0]["duplicate_count"] == 1


def test_consumer_commits_only_after_persistence_and_routes_failing_handler_to_dlq(
    isolated_workspace: TraceGuardConfig,
) -> None:
    cfg = isolated_workspace
    now_iso = datetime.now(UTC).isoformat()
    ev = TraceGuardEvent(
        event_type=EventType.ANOMALY_DETECTED,
        event_timestamp=now_iso,
        event_source="tests.phase6",
        pipeline_name="orders_ingestion",
        correlation_id="corr-retry",
        payload=_sample_payload_for(EventType.ANOMALY_DETECTED),
    )

    fake_cons = _FakeKafkaConsumer(
        [_FakeKafkaMessage(topic="traceguard.anomaly-events", value=ev.model_dump_json(), offset=5)]
    )
    consumer = TraceGuardKafkaConsumer(cfg, kafka_consumer=fake_cons)

    def _always_fail(_e: TraceGuardEvent) -> None:
        raise RuntimeError("Downstream handler DB contention")

    res = consumer.consume_batch(max_messages=5, inject_handler=_always_fail)
    assert res.dlq_routed_count == 1
    assert res.processed_count == 0
    dlq_entries = StreamingMetadataRepository(cfg.storage.metadata_db).list_dlq_entries()
    assert len(dlq_entries) == 1
    assert "Processing failed after" in dlq_entries[0]["failure_reason"]


def test_stream_processor_event_time_windows_and_late_arrival(
    isolated_workspace: TraceGuardConfig,
) -> None:
    cfg = isolated_workspace
    repo = StreamingMetadataRepository(cfg.storage.metadata_db)
    proc = StreamProcessor(cfg, repo)

    now_dt = datetime(2026, 6, 15, 14, 32, 10, tzinfo=UTC)
    late_dt = now_dt - timedelta(minutes=120)

    ev_on_time = TraceGuardEvent(
        event_type=EventType.ANOMALY_DETECTED,
        event_timestamp=(now_dt - timedelta(seconds=3)).isoformat(),
        event_source="tests.phase6",
        pipeline_name="daily_revenue_mart",
        correlation_id="corr-t1",
        payload=_sample_payload_for(EventType.ANOMALY_DETECTED),
    )
    ev_late = TraceGuardEvent(
        event_type=EventType.PIPELINE_RUN_FAILED,
        event_timestamp=late_dt.isoformat(),
        event_source="tests.phase6",
        pipeline_name="daily_revenue_mart",
        correlation_id="corr-t2",
        payload=_sample_payload_for(EventType.PIPELINE_RUN_FAILED),
    )

    r1 = proc.process_event(
        ev_on_time,
        topic="traceguard.anomaly-events",
        partition_id=0,
        kafka_offset=1,
        consumer_group="grp-w",
        processing_time_utc=now_dt,
    )
    r2 = proc.process_event(
        ev_late,
        topic="traceguard.pipeline-events",
        partition_id=0,
        kafka_offset=2,
        consumer_group="grp-w",
        processing_time_utc=now_dt,
    )
    assert not r1.is_late_event
    assert r1.latency_ms == 3000.0
    assert r2.is_late_event
    assert r2.latency_ms > 3600000.0

    # Tumbling buckets exist for both historical late window & current window across [1, 5, 10]
    for size in (1, 5, 10):
        wins = repo.list_window_metrics(window_size_minutes=size)
        assert len({w["window_start_utc"] for w in wins}) == 2

    # Observational window metrics must never create or modify recovery plans
    with sqlite3.connect(cfg.storage.metadata_db) as conn:
        cnt = conn.execute("SELECT COUNT(*) FROM recovery_plans").fetchone()[0]
        assert cnt == 0


# ---------------------------------------------------------------------------
# 15-20: PARQUET ARCHIVE, SIMULATOR ISOLATION, MIGRATION, CLI, & DASHBOARD
# ---------------------------------------------------------------------------
def test_parquet_event_archive_partitioning_and_dedup(
    isolated_workspace: TraceGuardConfig,
) -> None:
    cfg = isolated_workspace
    svc = StreamingService(cfg)
    ev = TraceGuardEvent(
        event_type=EventType.DATASET_VERSION_CREATED,
        event_timestamp="2026-06-15T10:15:00+00:00",
        event_source="tests.phase6",
        pipeline_name="orders_ingestion",
        dataset_id="silver.orders",
        correlation_id="corr-arch-1",
        payload=_sample_payload_for(EventType.DATASET_VERSION_CREATED),
    )
    fake_cons = _FakeKafkaConsumer(
        [_FakeKafkaMessage(topic="traceguard.lineage-events", value=ev.model_dump_json(), offset=0)]
    )
    TraceGuardKafkaConsumer(cfg, kafka_consumer=fake_cons).consume_batch(max_messages=5)

    res1 = svc.archive_events(max_records=100)
    assert res1["status"] == "ARCHIVED"
    assert res1["archived_count"] == 1
    arch_file = Path(res1["files"][0])
    assert arch_file.exists()
    assert "event_type=DATASET_VERSION_CREATED" in str(arch_file)
    assert "event_date=2026-06-15" in str(arch_file)

    tbl = pq.read_table(arch_file)
    assert tbl.num_rows == 1
    assert tbl.column("event_id").to_pylist() == [ev.event_id]

    # Repeated archive invocation must not duplicate already-archived records
    res2 = svc.archive_events(max_records=100)
    assert res2["status"] == "NO_PENDING_EVENTS"
    assert res2["archived_count"] == 0


def test_streaming_simulator_isolates_phase1_tables(
    isolated_workspace: TraceGuardConfig,
) -> None:
    cfg = isolated_workspace
    svc = StreamingService(cfg)
    with patch("traceguard.streaming.monitoring.is_broker_reachable", return_value=False):
        sim = svc.simulate(event_count=20, rate_per_second=100, seed=99)

    assert sim["status"] == "COMPLETED"
    assert sim["events_generated"] == 20
    assert sim["execution_provenance"] == "SIMULATED_TELEMETRY"
    assert sim["business_data_provenance"] == "SYNTHETIC_DEMO"
    assert sim["duplicates_suppressed"] >= 1
    assert sim["dlq_routed"] >= 1
    assert sim["archived_count"] >= 20

    # Phase 1 operational tables must remain empty after streaming simulation
    assert MetadataRepository(cfg.storage.metadata_db).list_runs() == []
    assert MetadataRepository(cfg.storage.metadata_db).list_incidents() == []


def test_phase6_sqlite_migration_preserves_prior_tables(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy_phase5.db"
    initialize_database(db_path)
    with sqlite3.connect(db_path) as conn:
        conn.execute("DROP TABLE IF EXISTS streaming_outbox")
        conn.execute("DROP TABLE IF EXISTS streaming_processed_events")
        conn.execute("DROP TABLE IF EXISTS streaming_dlq")
        conn.execute("DROP TABLE IF EXISTS streaming_window_metrics")
        conn.execute("DROP TABLE IF EXISTS streaming_archive_batches")
        conn.execute("DROP TABLE IF EXISTS streaming_consumer_metrics")
        conn.commit()

    # Running initialize_database again recreates streaming_* cleanly without touching existing rows
    initialize_database(db_path)
    with sqlite3.connect(db_path) as conn:
        tables = {
            r[0]
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
    for tbl in {
        "streaming_outbox",
        "streaming_processed_events",
        "streaming_dlq",
        "streaming_window_metrics",
        "streaming_archive_batches",
        "streaming_consumer_metrics",
        "pipeline_runs",
        "incidents",
        "recovery_plans",
    }:
        assert tbl in tables


def test_pipeline_monitor_atomic_outbox_transaction_rollback(
    isolated_workspace: TraceGuardConfig,
) -> None:
    """Verify PipelineMonitor binds pipeline_runs/incidents & outbox rows in one SQLite TX."""
    cfg = isolated_workspace
    repo = MetadataRepository(cfg.storage.metadata_db)
    repo.upsert_pipeline_definitions(cfg.pipelines_config.pipelines)
    monitor = PipelineMonitor(repo, get_logger(cfg.storage.logs_dir), config=cfg)

    run = monitor.start_run("orders_ingestion")
    assert len(repo.list_runs()) == 1
    outbox = StreamingMetadataRepository(cfg.storage.metadata_db).list_outbox()
    assert len(outbox) == 1
    assert outbox[0]["correlation_id"] == run.run_id

    # Simulate an aborted transaction: failing mid-transaction rolls back BOTH tables cleanly
    with pytest.raises(RuntimeError, match="Simulated mid-transaction crash"):
        with sqlite_connection(cfg.storage.metadata_db) as conn:
            repo.create_pipeline_run(
                run.model_copy(update={"run_id": "run-ghost-rollback"}),
                conn=conn,
            )
            raise RuntimeError("Simulated mid-transaction crash")

    assert [r["run_id"] for r in repo.list_runs()] == [run.run_id]
    assert len(StreamingMetadataRepository(cfg.storage.metadata_db).list_outbox()) == 1


def test_streaming_cli_commands_and_dashboard_render_offline(
    isolated_workspace: TraceGuardConfig,
) -> None:
    root = isolated_workspace.project_root

    with (
        patch("traceguard.streaming.topics.is_broker_reachable", return_value=False),
        patch("traceguard.streaming.monitoring.is_broker_reachable", return_value=False),
    ):
        r_status = runner.invoke(
            app, ["streaming", "broker", "status", "--project-root", str(root)]
        )
        assert r_status.exit_code == 0, r_status.stdout
        assert "OFFLINE" in r_status.stdout

        r_topics = runner.invoke(app, ["streaming", "topics", "list", "--project-root", str(root)])
        assert r_topics.exit_code == 0, r_topics.stdout
        assert "traceguard.pipeline-events" in r_topics.stdout

        r_sim = runner.invoke(
            app,
            [
                "streaming",
                "simulate",
                "--events",
                "15",
                "--rate",
                "100",
                "--project-root",
                str(root),
            ],
        )
        assert r_sim.exit_code == 0, r_sim.stdout
        assert "generated=15" in r_sim.stdout

        r_out = runner.invoke(app, ["streaming", "outbox", "--project-root", str(root)])
        assert r_out.exit_code == 0, r_out.stdout

        r_met = runner.invoke(app, ["streaming", "metrics", "--project-root", str(root)])
        assert r_met.exit_code == 0, r_met.stdout

        r_dlq = runner.invoke(app, ["streaming", "dlq", "--project-root", str(root)])
        assert r_dlq.exit_code == 0, r_dlq.stdout

        r_arch = runner.invoke(app, ["streaming", "archive", "--project-root", str(root)])
        assert r_arch.exit_code == 0, r_arch.stdout

        # Dashboard AppTest must render Section J cleanly with Kafka offline
        app_file = (
            Path(__file__).resolve().parents[1] / "src" / "traceguard" / "dashboard" / "app.py"
        )
        at = AppTest.from_file(str(app_file), default_timeout=20)
        at.run()
        assert not at.exception
        headers = [h.value for h in at.header]
        assert any("J. Real-Time Streaming Operations" in h for h in headers)


# ---------------------------------------------------------------------------
# OPTIONAL LIVE KAFKA KRAFT INTEGRATION TESTS (skipped when broker offline)
# ---------------------------------------------------------------------------
_DEFAULT_CFG = load_config(Path(__file__).resolve().parents[1])


@pytest.mark.skipif(
    not is_broker_reachable(_DEFAULT_CFG),
    reason=(
        "Local Kafka KRaft broker not running "
        "(start optionally via traceguard streaming broker start)."
    ),
)
def test_optional_live_kafka_kraft_end_to_end(isolated_workspace: TraceGuardConfig) -> None:
    """Validate live Kafka KRaft produce, consume, duplicate guard, DLQ, & Snappy archive."""
    from confluent_kafka import Consumer as RawConsumer
    from confluent_kafka import Producer as RawProducer
    from confluent_kafka import TopicPartition

    from traceguard.streaming.config import build_consumer_client_config

    cfg = isolated_workspace
    svc = StreamingService(cfg)
    svc.init_topics()

    group_id = f"tg-pytest-{uuid.uuid4().hex[:8]}"
    run_tag = f"live-e2e-{uuid.uuid4().hex[:8]}"
    ev = TraceGuardEvent(
        event_type=EventType.PIPELINE_RUN_STARTED,
        event_timestamp=datetime.now(UTC).isoformat(),
        event_source="tests.phase6_1.live_e2e",
        pipeline_name="orders_ingestion",
        traceguard_run_id=run_tag,
        correlation_id=run_tag,
        payload={"pipeline_name": "orders_ingestion"},
    )
    topic, key = resolve_topic_and_key(ev, cfg)

    # Seek fresh test group past historical validation offsets without deleting topic data
    raw_c = RawConsumer(build_consumer_client_config(cfg, group_id=group_id))
    md = raw_c.list_topics(topic, timeout=5.0)
    tail_tps: list[TopicPartition] = []
    for t_name, t_meta in md.topics.items():
        if t_name != topic:
            continue
        for pid in t_meta.partitions:
            _, high = raw_c.get_watermark_offsets(TopicPartition(t_name, pid), timeout=3.0)
            if high >= 0:
                tail_tps.append(TopicPartition(t_name, pid, high))
    if tail_tps:
        raw_c.commit(offsets=tail_tps, asynchronous=False)
    raw_c.close()

    svc.repo.enqueue_outbox(event=ev, topic=topic, partition_key=key)
    pub = svc.dispatch_outbox(batch_size=10)
    assert pub.published == 1

    cons = svc.consumer.consume_batch(
        group_id=group_id,
        topics=[topic],
        max_messages=50,
        max_duration_seconds=15.0,
    )
    assert cons.status == "COMPLETED"
    seen = {r["event_id"] for r in svc.repo.list_processed_events(limit=200)}
    assert ev.event_id in seen

    # Duplicate delivery using exact same event_id against live Kafka
    ok, _, err = svc.dispatcher.producer.publish_raw(
        topic=topic,
        key=key,
        value_json=ev.model_dump_json(),
        event_id=ev.event_id,
        validate_json_schema=False,
    )
    assert ok, err
    dup_res = svc.consumer.consume_batch(
        group_id=group_id,
        topics=[topic],
        max_messages=50,
        max_duration_seconds=10.0,
    )
    assert dup_res.duplicate_count >= 1

    # Poison message routed to live DLQ
    raw_p = RawProducer({"bootstrap.servers": cfg.streaming_config.kafka.bootstrap_servers})
    raw_p.produce(topic=topic, key=b"poison", value=b"{malformed-pytest-json")
    raw_p.flush(5.0)
    dlq_res = svc.consumer.consume_batch(
        group_id=group_id,
        topics=[topic],
        max_messages=50,
        max_duration_seconds=10.0,
    )
    assert dlq_res.dlq_routed_count >= 1

    # Archive consumed records cleanly & verify Snappy compression + unique event_id
    arch = svc.archive_events(max_records=200)
    assert arch["status"] == "ARCHIVED"
    arch_files = svc.archive_service.list_archive_files()
    assert arch_files
    found_in_parquet = False
    for fpath in arch_files:
        tbl = pq.read_table(fpath)
        if ev.event_id in tbl.column("event_id").to_pylist():
            found_in_parquet = True
        with pq.ParquetFile(fpath) as pf:
            assert pf.metadata.row_group(0).column(0).compression == "SNAPPY"
    assert found_in_parquet
