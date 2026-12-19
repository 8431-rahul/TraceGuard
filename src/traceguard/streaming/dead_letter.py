"""Dead-letter queue (DLQ) persistence, Kafka routing, & safe replay validation."""

from __future__ import annotations

import json
import uuid

from traceguard.config.loader import TraceGuardConfig
from traceguard.streaming.outbox import StreamingMetadataRepository
from traceguard.streaming.producer import TraceGuardKafkaProducer
from traceguard.streaming.schema_registry import validate_event_schema
from traceguard.streaming.topics import is_broker_reachable


class DeadLetterService:
    """Persists poison/malformed events to SQLite streaming_dlq and best-effort Kafka DLQ."""

    def __init__(
        self,
        config: TraceGuardConfig,
        *,
        repo: StreamingMetadataRepository | None = None,
        producer: TraceGuardKafkaProducer | None = None,
    ) -> None:
        self.config = config
        self.repo = repo or StreamingMetadataRepository(config.storage.metadata_db)
        self.producer = producer or TraceGuardKafkaProducer(config)

    def send_to_dlq(
        self,
        *,
        original_topic: str,
        raw_event: str,
        failure_reason: str,
        attempt_count: int,
        consumer_group: str,
        event_id: str | None = None,
    ) -> str:
        dlq_id = f"dlq-{uuid.uuid4().hex[:12]}"
        if event_id is None:
            try:
                parsed = json.loads(raw_event)
                if isinstance(parsed, dict) and parsed.get("event_id"):
                    event_id = str(parsed["event_id"])
            except Exception:
                pass

        dlq_topic = self.config.streaming_config.topics.dlq.name
        kafka_sent = False
        if self.producer._custom_producer is not None or is_broker_reachable(self.config):
            dlq_envelope = json.dumps(
                {
                    "dlq_id": dlq_id,
                    "event_id": event_id,
                    "original_topic": original_topic,
                    "failure_reason": failure_reason,
                    "attempt_count": attempt_count,
                    "consumer_group": consumer_group,
                    "raw_event": raw_event[:4000],
                }
            )
            ok, _, _ = self.producer.publish_raw(
                topic=dlq_topic,
                key=event_id or dlq_id,
                value_json=dlq_envelope,
                event_id=event_id or dlq_id,
                validate_json_schema=False,
            )
            kafka_sent = ok

        self.repo.record_dlq_entry(
            dlq_id=dlq_id,
            event_id=event_id,
            original_topic=original_topic,
            raw_event=raw_event,
            failure_reason=failure_reason,
            attempt_count=attempt_count,
            consumer_group=consumer_group,
            dlq_published_to_kafka=kafka_sent,
        )
        return dlq_id

    def validate_before_replay(self, dlq_id: str) -> dict:
        """Strictly block replaying invalid DLQ payloads unless schema validation passes."""
        row = self.repo.get_dlq_entry(dlq_id)
        if row is None:
            raise ValueError(f"DLQ entry not found: {dlq_id}")
        raw = str(row["raw_event"])
        payload = json.loads(raw)
        validate_event_schema(payload)
        return payload
