"""High-level Phase 6 Streaming facade & non-blocking event emission helper."""

from __future__ import annotations

import logging
import sqlite3
import subprocess
import uuid
from datetime import UTC, datetime
from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.streaming.archive import EventArchiveService
from traceguard.streaming.config import compose_file_path
from traceguard.streaming.consumer import TraceGuardKafkaConsumer
from traceguard.streaming.dead_letter import DeadLetterService
from traceguard.streaming.dispatcher import OutboxDispatcher
from traceguard.streaming.models import (
    BrokerStatus,
    ConsumerRunResult,
    EventType,
    ProducerMetrics,
    TraceGuardEvent,
)
from traceguard.streaming.monitoring import StreamingMonitorService, StreamingSimulator
from traceguard.streaming.outbox import StreamingMetadataRepository, insert_outbox_row
from traceguard.streaming.schema_registry import resolve_topic_and_key, validate_event_schema
from traceguard.streaming.topics import TopicAdminService, is_broker_reachable

logger = logging.getLogger("traceguard.streaming")


class StreamingService:
    """Unified entry point for Kafka broker lifecycle, outbox dispatch, consume, & archive."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.repo = StreamingMetadataRepository(config.storage.metadata_db)
        self.topics = TopicAdminService(config)
        self.dispatcher = OutboxDispatcher(config, repo=self.repo)
        self.consumer = TraceGuardKafkaConsumer(config, repo=self.repo)
        self.dlq = DeadLetterService(config, repo=self.repo)
        self.archive_service = EventArchiveService(config, repo=self.repo)
        self.monitor = StreamingMonitorService(config, repo=self.repo)
        self.simulator = StreamingSimulator(config, repo=self.repo)

    def broker_status(self) -> BrokerStatus:
        return self.topics.get_broker_status()

    def start_broker(self) -> tuple[bool, str]:
        compose_path = compose_file_path(self.config)
        if not compose_path.exists():
            return False, f"Compose file not found: {compose_path}"
        cmd = [
            "docker",
            "compose",
            "--profile",
            "streaming",
            "-p",
            "traceguard-kafka",
            "-f",
            str(compose_path),
            "up",
            "-d",
        ]
        try:
            proc = subprocess.run(
                cmd,
                cwd=str(self.config.project_root),
                capture_output=True,
                text=True,
                timeout=120,
            )
            if proc.returncode != 0:
                msg = proc.stderr.strip() or proc.stdout.strip() or "docker compose failed"
                return False, f"Failed to start Kafka broker: {msg}"
            return True, proc.stdout.strip() or "Kafka KRaft container started cleanly."
        except FileNotFoundError:
            return False, "Docker CLI not found on PATH."
        except Exception as exc:
            return False, f"Broker startup error: {exc}"

    def stop_broker(self) -> tuple[bool, str]:
        compose_path = compose_file_path(self.config)
        if not compose_path.exists():
            return False, f"Compose file not found: {compose_path}"
        cmd = [
            "docker",
            "compose",
            "--profile",
            "streaming",
            "-p",
            "traceguard-kafka",
            "-f",
            str(compose_path),
            "stop",
        ]
        try:
            proc = subprocess.run(
                cmd,
                cwd=str(self.config.project_root),
                capture_output=True,
                text=True,
                timeout=90,
            )
            if proc.returncode != 0:
                msg = proc.stderr.strip() or proc.stdout.strip() or "docker compose stop failed"
                return False, f"Failed to stop Kafka broker: {msg}"
            return True, proc.stdout.strip() or "Kafka KRaft container stopped cleanly."
        except FileNotFoundError:
            return False, "Docker CLI not found on PATH."
        except Exception as exc:
            return False, f"Broker stop error: {exc}"

    def init_topics(self) -> list[dict[str, Any]]:
        return self.topics.init_topics()

    def list_topics(self) -> list[dict[str, Any]]:
        return self.topics.list_topics()

    def emit_event(
        self,
        *,
        event_type: EventType,
        event_source: str,
        payload: dict[str, Any],
        traceguard_run_id: str | None = None,
        pipeline_name: str | None = None,
        incident_id: str | None = None,
        dataset_id: str | None = None,
        execution_provenance: str = "OBSERVED_LOCAL_EXECUTION",
        business_data_provenance: str = "SYNTHETIC_DEMO",
        correlation_id: str | None = None,
        event_timestamp: str | None = None,
        conn: sqlite3.Connection | None = None,
    ) -> str:
        """Validate, enqueue into SQLite outbox, & optionally auto-dispatch if configured."""
        event = TraceGuardEvent(
            event_type=event_type,
            event_timestamp=event_timestamp or datetime.now(UTC).isoformat(),
            event_source=event_source,
            traceguard_run_id=traceguard_run_id,
            pipeline_name=pipeline_name,
            incident_id=incident_id,
            dataset_id=dataset_id,
            execution_provenance=execution_provenance,
            business_data_provenance=business_data_provenance,
            correlation_id=correlation_id or traceguard_run_id or incident_id or str(uuid.uuid4()),
            payload=payload,
        )
        validated = validate_event_schema(event)
        topic, partition_key = resolve_topic_and_key(validated, self.config)
        outbox_id = self.repo.enqueue_outbox(
            event=validated,
            topic=topic,
            partition_key=partition_key,
            conn=conn,
        )
        if (
            conn is None
            and self.config.streaming_config.kafka.auto_dispatch_when_broker_online
            and is_broker_reachable(self.config)
        ):
            self.dispatcher.dispatch_pending(batch_size=10)
        return outbox_id

    def dispatch_outbox(self, *, batch_size: int | None = None) -> ProducerMetrics:
        return self.dispatcher.dispatch_pending(batch_size=batch_size)

    def consume_events(
        self,
        *,
        group_id: str | None = None,
        max_messages: int | None = None,
        timeout_seconds: float | None = None,
    ) -> ConsumerRunResult:
        return self.consumer.consume_batch(
            group_id=group_id,
            max_messages=max_messages,
            max_duration_seconds=timeout_seconds,
        )

    def archive_events(self, *, max_records: int | None = None) -> dict[str, Any]:
        return self.archive_service.archive_pending_events(max_records=max_records)

    def replay_dlq_entry(self, dlq_id: str) -> str:
        """Re-enqueue a validated DLQ message into the outbox; blocks permanent bad records."""
        parsed = self.dlq.validate_before_replay(dlq_id)
        event = validate_event_schema(parsed)
        topic, key = resolve_topic_and_key(event, self.config)
        return self.repo.enqueue_outbox(event=event, topic=topic, partition_key=key)

    def simulate(
        self,
        *,
        event_count: int = 30,
        rate_per_second: int = 50,
        seed: int = 42,
    ) -> dict[str, Any]:
        return self.simulator.run_simulation(
            event_count=event_count,
            rate_per_second=rate_per_second,
            seed=seed,
        )

    def dashboard_snapshot(self) -> dict[str, Any]:
        return self.monitor.get_dashboard_snapshot()


def emit_traceguard_event(
    config: TraceGuardConfig | None,
    *,
    event_type: EventType,
    event_source: str,
    payload: dict[str, Any],
    traceguard_run_id: str | None = None,
    pipeline_name: str | None = None,
    incident_id: str | None = None,
    dataset_id: str | None = None,
    execution_provenance: str = "OBSERVED_LOCAL_EXECUTION",
    business_data_provenance: str = "SYNTHETIC_DEMO",
    correlation_id: str | None = None,
    event_timestamp: str | None = None,
    conn: sqlite3.Connection | None = None,
) -> str | None:
    """Safe, fail-open operational outbox emitter used across Phases 1-5.

    When ``conn`` is provided, inserts directly inside the caller's open SQLite transaction
    for same-transaction ACID atomicity without risking nested connection locks.
    """
    if config is None or not config.streaming_config.kafka.enabled:
        return None
    try:
        if conn is not None:
            event = TraceGuardEvent(
                event_type=event_type,
                event_timestamp=event_timestamp or datetime.now(UTC).isoformat(),
                event_source=event_source,
                traceguard_run_id=traceguard_run_id,
                pipeline_name=pipeline_name,
                incident_id=incident_id,
                dataset_id=dataset_id,
                execution_provenance=execution_provenance,
                business_data_provenance=business_data_provenance,
                correlation_id=(
                    correlation_id or traceguard_run_id or incident_id or str(uuid.uuid4())
                ),
                payload=payload,
            )
            validated = validate_event_schema(event)
            topic, partition_key = resolve_topic_and_key(validated, config)
            return insert_outbox_row(
                conn,
                event=validated,
                topic=topic,
                partition_key=partition_key,
            )
        svc = StreamingService(config)
        return svc.emit_event(
            event_type=event_type,
            event_source=event_source,
            payload=payload,
            traceguard_run_id=traceguard_run_id,
            pipeline_name=pipeline_name,
            incident_id=incident_id,
            dataset_id=dataset_id,
            execution_provenance=execution_provenance,
            business_data_provenance=business_data_provenance,
            correlation_id=correlation_id,
            event_timestamp=event_timestamp,
        )
    except Exception as exc:  # pragma: no cover - defensive boundary
        logger.warning("Non-fatal outbox emission error (%s): %s", event_type.value, exc)
        return None
