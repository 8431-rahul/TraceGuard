"""Explicit Spark schemas, rejection taxonomy, & PII redaction rules for Phase 7B."""

from __future__ import annotations

import re

from pyspark.sql.types import (
    BooleanType,
    DateType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from traceguard.streaming.models import EventType

SUPPORTED_EVENT_VERSIONS: frozenset[str] = frozenset({"1.0"})
VALID_EVENT_TYPES: frozenset[str] = frozenset(e.value for e in EventType)

REJECTION_MALFORMED_JSON = "MALFORMED_JSON"
REJECTION_MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
REJECTION_UNSUPPORTED_EVENT_VERSION = "UNSUPPORTED_EVENT_VERSION"
REJECTION_INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
REJECTION_INVALID_EVENT_TYPE = "INVALID_EVENT_TYPE"
REJECTION_PAYLOAD_VALIDATION_FAILED = "PAYLOAD_VALIDATION_FAILED"

ALL_REJECTION_REASONS: tuple[str, ...] = (
    REJECTION_MALFORMED_JSON,
    REJECTION_MISSING_REQUIRED_FIELD,
    REJECTION_UNSUPPORTED_EVENT_VERSION,
    REJECTION_INVALID_TIMESTAMP,
    REJECTION_INVALID_EVENT_TYPE,
    REJECTION_PAYLOAD_VALIDATION_FAILED,
)

# Raw JSON input schema mirroring Phase 6 TraceGuardEvent envelope
RAW_EVENT_ENVELOPE_STRUCT = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_version", StringType(), True),
        StructField("event_timestamp", StringType(), True),
        StructField("event_source", StringType(), True),
        StructField("traceguard_run_id", StringType(), True),
        StructField("pipeline_name", StringType(), True),
        StructField("incident_id", StringType(), True),
        StructField("dataset_id", StringType(), True),
        StructField("execution_provenance", StringType(), True),
        StructField("business_data_provenance", StringType(), True),
        StructField("correlation_id", StringType(), True),
        StructField("payload", StringType(), True),
    ]
)

OPERATIONAL_EVENT_SPARK_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("event_version", StringType(), False),
        StructField("event_timestamp", TimestampType(), False),
        StructField("event_date", DateType(), False),
        StructField("event_source", StringType(), False),
        StructField("traceguard_run_id", StringType(), True),
        StructField("pipeline_name", StringType(), True),
        StructField("incident_id", StringType(), True),
        StructField("dataset_id", StringType(), True),
        StructField("execution_provenance", StringType(), False),
        StructField("business_data_provenance", StringType(), False),
        StructField("correlation_id", StringType(), False),
        StructField("payload_json", StringType(), False),
        StructField("kafka_topic", StringType(), False),
        StructField("kafka_partition", IntegerType(), False),
        StructField("kafka_offset", LongType(), False),
        StructField("kafka_timestamp", TimestampType(), True),
        StructField("ingestion_timestamp", TimestampType(), False),
        StructField("processing_timestamp", TimestampType(), False),
        StructField("stream_batch_id", LongType(), False),
        StructField("schema_validation_status", StringType(), False),
        StructField("is_late_event", BooleanType(), False),
    ]
)

REJECTED_EVENT_SPARK_SCHEMA = StructType(
    [
        StructField("rejection_id", StringType(), False),
        StructField("kafka_topic", StringType(), False),
        StructField("kafka_partition", IntegerType(), False),
        StructField("kafka_offset", LongType(), False),
        StructField("kafka_timestamp", TimestampType(), True),
        StructField("event_id", StringType(), True),
        StructField("event_version", StringType(), True),
        StructField("validation_failure_reason", StringType(), False),
        StructField("redacted_message_excerpt", StringType(), False),
        StructField("rejection_timestamp", TimestampType(), False),
        StructField("processing_timestamp", TimestampType(), False),
        StructField("stream_batch_id", LongType(), False),
    ]
)

PIPELINE_METRICS_1M_SPARK_SCHEMA = StructType(
    [
        StructField("window_start", TimestampType(), False),
        StructField("window_end", TimestampType(), False),
        StructField("pipeline_name", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("event_count", LongType(), False),
        StructField("failure_count", LongType(), False),
        StructField("quality_failure_count", LongType(), False),
        StructField("anomaly_count", LongType(), False),
        StructField("recovery_success_count", LongType(), False),
        StructField("recovery_failure_count", LongType(), False),
        StructField("late_event_count", LongType(), False),
        StructField("processing_timestamp", TimestampType(), False),
    ]
)

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_PHONE_RE = re.compile(r"\b(?:\+?\d[\d\s\-()]{7,}\d)\b")
_SECRET_RE = re.compile(
    r"(?i)(api[_-]?key|token|secret|password)\s*[:=]\s*['\"]?[A-Za-z0-9_\-]{6,}['\"]?"
)


def redact_sensitive_excerpt(text: str, *, max_len: int = 320) -> str:
    """Strip emails, phone numbers, and secret tokens from stored raw excerpts."""
    cleaned = _EMAIL_RE.sub("[REDACTED_EMAIL]", text or "")
    cleaned = _PHONE_RE.sub("[REDACTED_PHONE]", cleaned)
    cleaned = _SECRET_RE.sub(r"\1=[REDACTED_SECRET]", cleaned)
    cleaned = " ".join(cleaned.split())
    if len(cleaned) > max_len:
        return cleaned[: max_len - 3] + "..."
    return cleaned
