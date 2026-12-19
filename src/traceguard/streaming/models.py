"""Versioned Pydantic event taxonomy & streaming domain schemas for Phase 6."""

from __future__ import annotations

import uuid
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field, field_validator


class EventType(StrEnum):
    """All 12 supported operational event types."""

    PIPELINE_RUN_STARTED = "PIPELINE_RUN_STARTED"
    PIPELINE_RUN_COMPLETED = "PIPELINE_RUN_COMPLETED"
    PIPELINE_RUN_FAILED = "PIPELINE_RUN_FAILED"
    QUALITY_CHECK_COMPLETED = "QUALITY_CHECK_COMPLETED"
    QUALITY_CHECK_FAILED = "QUALITY_CHECK_FAILED"
    ANOMALY_DETECTED = "ANOMALY_DETECTED"
    INCIDENT_CREATED = "INCIDENT_CREATED"
    DATASET_VERSION_CREATED = "DATASET_VERSION_CREATED"
    RECOVERY_PLAN_APPROVED = "RECOVERY_PLAN_APPROVED"
    RECOVERY_EXECUTION_STARTED = "RECOVERY_EXECUTION_STARTED"
    RECOVERY_EXECUTION_COMPLETED = "RECOVERY_EXECUTION_COMPLETED"
    RECOVERY_EXECUTION_FAILED = "RECOVERY_EXECUTION_FAILED"


class OutboxStatus(StrEnum):
    """Transactional outbox message lifecycle state."""

    PENDING = "PENDING"
    PUBLISHING = "PUBLISHING"
    PUBLISHED = "PUBLISHED"
    FAILED = "FAILED"


_FORBIDDEN_PII_KEYS = {
    "email",
    "customer_name",
    "phone",
    "phone_number",
    "ssn",
    "credit_card",
    "raw_rows",
    "raw_records",
    "customer_records",
    "order_records",
}


class TraceGuardEvent(BaseModel):
    """Strict versioned operational metadata event envelope (never contains raw business rows)."""

    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: EventType
    event_version: str = "1.0"
    event_timestamp: str
    event_source: str
    traceguard_run_id: str | None = None
    pipeline_name: str | None = None
    incident_id: str | None = None
    dataset_id: str | None = None
    execution_provenance: str = "OBSERVED_LOCAL_EXECUTION"
    business_data_provenance: str = "SYNTHETIC_DEMO"
    correlation_id: str
    payload: dict[str, Any] = Field(default_factory=dict)

    @field_validator("event_id")
    @classmethod
    def validate_uuid(cls, v: str) -> str:
        uuid.UUID(str(v))
        return str(v)

    @field_validator("event_version")
    @classmethod
    def validate_version(cls, v: str) -> str:
        if v not in {"1.0"}:
            raise ValueError(f"Unsupported event_version '{v}'. Expected '1.0'.")
        return v

    @field_validator("payload")
    @classmethod
    def reject_sensitive_business_payload(cls, v: dict[str, Any]) -> dict[str, Any]:
        for key in v:
            if str(key).lower() in _FORBIDDEN_PII_KEYS:
                raise ValueError(
                    f"Forbidden raw/PII field '{key}' in event payload; emit metadata only."
                )
        return v


class BrokerStatus(BaseModel):
    """Point-in-time local Kafka broker availability & topic/partition diagnostic."""

    available: bool
    bootstrap_servers: str
    connection_state: str  # ONLINE | OFFLINE | NOT_CONFIGURED
    cluster_id: str | None = None
    topics: list[dict[str, Any]] = Field(default_factory=list)
    consumer_groups: list[dict[str, Any]] = Field(default_factory=list)
    message: str


class ProducerMetrics(BaseModel):
    """Metrics returned after dispatching or producing events."""

    attempted: int = 0
    published: int = 0
    failed: int = 0
    retried: int = 0
    broker_available: bool = False
    avg_publish_latency_ms: float = 0.0
    last_error: str | None = None


class ConsumerRunResult(BaseModel):
    """Bounded consumer batch result preserving at-least-once + idempotency stats."""

    consumer_run_id: str
    consumer_group: str
    status: str  # COMPLETED | OFFLINE | ERROR
    polled_count: int = 0
    processed_count: int = 0
    duplicate_count: int = 0
    failed_count: int = 0
    dlq_routed_count: int = 0
    max_lag_estimate: int | None = None
    avg_latency_ms: float = 0.0
    throughput_events_per_sec: float = 0.0
    duration_seconds: float = 0.0
    message: str = ""


class DLQRecord(BaseModel):
    """Dead-letter record captured on permanent failure or poison message."""

    dlq_id: str
    event_id: str | None = None
    original_topic: str
    raw_event: str
    failure_reason: str
    attempt_count: int = 1
    consumer_group: str = "traceguard-observability"
    dlq_published_to_kafka: bool = False
    created_timestamp: str
