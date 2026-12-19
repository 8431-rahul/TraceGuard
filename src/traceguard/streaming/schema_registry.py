"""Explicit versioned event schema registry & routing helpers."""

from __future__ import annotations

from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.streaming.models import EventType, TraceGuardEvent

_REQUIRED_PAYLOAD_FIELDS: dict[tuple[EventType, str], set[str]] = {
    (EventType.PIPELINE_RUN_STARTED, "1.0"): {"pipeline_name"},
    (EventType.PIPELINE_RUN_COMPLETED, "1.0"): {
        "execution_status",
        "records_read",
        "records_written",
    },
    (EventType.PIPELINE_RUN_FAILED, "1.0"): {"error_message"},
    (EventType.QUALITY_CHECK_COMPLETED, "1.0"): {"dataset_name", "overall_status"},
    (EventType.QUALITY_CHECK_FAILED, "1.0"): {"dataset_name", "failed_checks"},
    (EventType.ANOMALY_DETECTED, "1.0"): {"anomaly_id", "detector_name", "severity"},
    (EventType.INCIDENT_CREATED, "1.0"): {"incident_id", "incident_type", "severity"},
    (EventType.DATASET_VERSION_CREATED, "1.0"): {
        "dataset_id",
        "dataset_version_id",
        "version_status",
    },
    (EventType.RECOVERY_PLAN_APPROVED, "1.0"): {"plan_id", "plan_hash", "recovery_action"},
    (EventType.RECOVERY_EXECUTION_STARTED, "1.0"): {"execution_id", "plan_id", "action_type"},
    (EventType.RECOVERY_EXECUTION_COMPLETED, "1.0"): {
        "execution_id",
        "plan_id",
        "reconciliation_status",
    },
    (EventType.RECOVERY_EXECUTION_FAILED, "1.0"): {"execution_id", "plan_id"},
}


class SchemaValidationError(ValueError):
    """Raised when an event violates its registered schema version."""


def validate_event_schema(event: TraceGuardEvent | dict[str, Any]) -> TraceGuardEvent:
    """Validate envelope structure, version, and required payload fields per event type."""
    try:
        parsed = (
            event
            if isinstance(event, TraceGuardEvent)
            else TraceGuardEvent.model_validate(event)
        )
    except Exception as exc:
        raise SchemaValidationError(f"Invalid event envelope: {exc}") from exc

    key = (parsed.event_type, parsed.event_version)
    if key not in _REQUIRED_PAYLOAD_FIELDS:
        raise SchemaValidationError(
            f"No schema registered for ({parsed.event_type.value}, v{parsed.event_version})."
        )
    missing = sorted(_REQUIRED_PAYLOAD_FIELDS[key] - set(parsed.payload.keys()))
    if missing:
        raise SchemaValidationError(
            f"Event '{parsed.event_type.value}' v{parsed.event_version} missing required payload "
            f"fields: {missing}."
        )
    return parsed


def resolve_topic_and_key(
    event: TraceGuardEvent,
    config: TraceGuardConfig,
) -> tuple[str, str]:
    """Map an event cleanly to its configured Kafka topic and ordering partition key."""
    topics = config.streaming_config.topics
    if event.event_type in {
        EventType.PIPELINE_RUN_STARTED,
        EventType.PIPELINE_RUN_COMPLETED,
        EventType.PIPELINE_RUN_FAILED,
    }:
        t = topics.pipeline_events
    elif event.event_type in {
        EventType.QUALITY_CHECK_COMPLETED,
        EventType.QUALITY_CHECK_FAILED,
    }:
        t = topics.quality_events
    elif event.event_type == EventType.ANOMALY_DETECTED:
        t = topics.anomaly_events
    elif event.event_type == EventType.INCIDENT_CREATED:
        t = topics.incident_events
    elif event.event_type == EventType.DATASET_VERSION_CREATED:
        t = topics.lineage_events
    else:
        t = topics.recovery_events

    key_field = t.partition_key_field
    raw_key = getattr(event, key_field, None) or event.payload.get(key_field)
    if not raw_key:
        raw_key = (
            event.pipeline_name
            or event.incident_id
            or event.dataset_id
            or event.correlation_id
        )
    return t.name, str(raw_key)


def supported_schema_manifest() -> list[dict[str, Any]]:
    """Return all registered (event_type, version, required_payload_fields)."""
    return [
        {
            "event_type": et.value,
            "event_version": ver,
            "required_payload_fields": sorted(req),
        }
        for (et, ver), req in sorted(_REQUIRED_PAYLOAD_FIELDS.items(), key=lambda x: x[0][0].value)
    ]
