"""Deterministic Phase 6 JSON envelope parser, validator, PII redactor, & batch dedup."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, date, datetime, timedelta
from typing import Any

from traceguard.spark_engine.streaming_schema import (
    REJECTION_INVALID_EVENT_TYPE,
    REJECTION_INVALID_TIMESTAMP,
    REJECTION_MALFORMED_JSON,
    REJECTION_MISSING_REQUIRED_FIELD,
    REJECTION_PAYLOAD_VALIDATION_FAILED,
    REJECTION_UNSUPPORTED_EVENT_VERSION,
    SUPPORTED_EVENT_VERSIONS,
    VALID_EVENT_TYPES,
    redact_sensitive_excerpt,
)
from traceguard.streaming.schema_registry import validate_event_schema


def _parse_utc_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    if not isinstance(value, str) or not value.strip():
        return None
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
        return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def _build_rejected_row(
    *,
    kafka_topic: str,
    kafka_partition: int,
    kafka_offset: int,
    kafka_timestamp: datetime | None,
    event_id: str | None,
    event_version: str | None,
    reason: str,
    raw_text: str,
    processing_time: datetime,
    batch_id: int,
) -> dict[str, Any]:
    return {
        "rejection_id": f"rej-{kafka_topic}-{kafka_partition}-{kafka_offset}",
        "kafka_topic": str(kafka_topic),
        "kafka_partition": int(kafka_partition),
        "kafka_offset": int(kafka_offset),
        "kafka_timestamp": kafka_timestamp,
        "event_id": event_id,
        "event_version": event_version,
        "validation_failure_reason": reason,
        "redacted_message_excerpt": redact_sensitive_excerpt(raw_text),
        "rejection_timestamp": processing_time,
        "processing_timestamp": processing_time,
        "stream_batch_id": int(batch_id),
    }


def parse_and_classify_kafka_record(
    raw_value: bytes | bytearray | str | None,
    *,
    kafka_topic: str,
    kafka_partition: int,
    kafka_offset: int,
    kafka_timestamp: datetime | None = None,
    batch_id: int = 0,
    processing_time: datetime | None = None,
    watermark_delay_minutes: int = 10,
    max_seen_event_ts: datetime | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Validate and classify one raw Kafka record into accepted OR rejected dict."""
    proc_dt = _parse_utc_timestamp(processing_time) or datetime.now(UTC)
    k_ts = _parse_utc_timestamp(kafka_timestamp) if kafka_timestamp is not None else None

    if raw_value is None:
        return None, _build_rejected_row(
            kafka_topic=kafka_topic,
            kafka_partition=kafka_partition,
            kafka_offset=kafka_offset,
            kafka_timestamp=k_ts,
            event_id=None,
            event_version=None,
            reason=REJECTION_MALFORMED_JSON,
            raw_text="<null Kafka value>",
            processing_time=proc_dt,
            batch_id=batch_id,
        )

    if isinstance(raw_value, (bytes, bytearray)):
        try:
            raw_text = bytes(raw_value).decode("utf-8")
        except UnicodeDecodeError:
            return None, _build_rejected_row(
                kafka_topic=kafka_topic,
                kafka_partition=kafka_partition,
                kafka_offset=kafka_offset,
                kafka_timestamp=k_ts,
                event_id=None,
                event_version=None,
                reason=REJECTION_MALFORMED_JSON,
                raw_text="<invalid UTF-8 bytes>",
                processing_time=proc_dt,
                batch_id=batch_id,
            )
    else:
        raw_text = str(raw_value)

    try:
        obj = json.loads(raw_text)
    except json.JSONDecodeError:
        return None, _build_rejected_row(
            kafka_topic=kafka_topic,
            kafka_partition=kafka_partition,
            kafka_offset=kafka_offset,
            kafka_timestamp=k_ts,
            event_id=None,
            event_version=None,
            reason=REJECTION_MALFORMED_JSON,
            raw_text=raw_text,
            processing_time=proc_dt,
            batch_id=batch_id,
        )

    if not isinstance(obj, dict):
        return None, _build_rejected_row(
            kafka_topic=kafka_topic,
            kafka_partition=kafka_partition,
            kafka_offset=kafka_offset,
            kafka_timestamp=k_ts,
            event_id=None,
            event_version=None,
            reason=REJECTION_MALFORMED_JSON,
            raw_text=raw_text,
            processing_time=proc_dt,
            batch_id=batch_id,
        )

    raw_event_id = str(obj["event_id"]) if obj.get("event_id") is not None else None
    raw_version = str(obj["event_version"]) if obj.get("event_version") is not None else None

    if raw_version is None or raw_version not in SUPPORTED_EVENT_VERSIONS:
        return None, _build_rejected_row(
            kafka_topic=kafka_topic,
            kafka_partition=kafka_partition,
            kafka_offset=kafka_offset,
            kafka_timestamp=k_ts,
            event_id=raw_event_id,
            event_version=raw_version,
            reason=(
                REJECTION_MISSING_REQUIRED_FIELD
                if raw_version is None
                else REJECTION_UNSUPPORTED_EVENT_VERSION
            ),
            raw_text=raw_text,
            processing_time=proc_dt,
            batch_id=batch_id,
        )

    raw_type = obj.get("event_type")
    if raw_type is None or not str(raw_type).strip():
        return None, _build_rejected_row(
            kafka_topic=kafka_topic,
            kafka_partition=kafka_partition,
            kafka_offset=kafka_offset,
            kafka_timestamp=k_ts,
            event_id=raw_event_id,
            event_version=raw_version,
            reason=REJECTION_MISSING_REQUIRED_FIELD,
            raw_text=raw_text,
            processing_time=proc_dt,
            batch_id=batch_id,
        )
    if str(raw_type) not in VALID_EVENT_TYPES:
        return None, _build_rejected_row(
            kafka_topic=kafka_topic,
            kafka_partition=kafka_partition,
            kafka_offset=kafka_offset,
            kafka_timestamp=k_ts,
            event_id=raw_event_id,
            event_version=raw_version,
            reason=REJECTION_INVALID_EVENT_TYPE,
            raw_text=raw_text,
            processing_time=proc_dt,
            batch_id=batch_id,
        )

    parsed_ts = _parse_utc_timestamp(obj.get("event_timestamp"))
    if parsed_ts is None:
        reason = (
            REJECTION_MISSING_REQUIRED_FIELD
            if not obj.get("event_timestamp")
            else REJECTION_INVALID_TIMESTAMP
        )
        return None, _build_rejected_row(
            kafka_topic=kafka_topic,
            kafka_partition=kafka_partition,
            kafka_offset=kafka_offset,
            kafka_timestamp=k_ts,
            event_id=raw_event_id,
            event_version=raw_version,
            reason=reason,
            raw_text=raw_text,
            processing_time=proc_dt,
            batch_id=batch_id,
        )

    for req_field in ("event_id", "event_source", "correlation_id"):
        if not obj.get(req_field):
            return None, _build_rejected_row(
                kafka_topic=kafka_topic,
                kafka_partition=kafka_partition,
                kafka_offset=kafka_offset,
                kafka_timestamp=k_ts,
                event_id=raw_event_id,
                event_version=raw_version,
                reason=REJECTION_MISSING_REQUIRED_FIELD,
                raw_text=raw_text,
                processing_time=proc_dt,
                batch_id=batch_id,
            )

    try:
        uuid.UUID(str(obj["event_id"]))
    except ValueError:
        return None, _build_rejected_row(
            kafka_topic=kafka_topic,
            kafka_partition=kafka_partition,
            kafka_offset=kafka_offset,
            kafka_timestamp=k_ts,
            event_id=raw_event_id,
            event_version=raw_version,
            reason=REJECTION_MISSING_REQUIRED_FIELD,
            raw_text=raw_text,
            processing_time=proc_dt,
            batch_id=batch_id,
        )

    payload_val = obj.get("payload")
    if payload_val is not None and not isinstance(payload_val, dict):
        return None, _build_rejected_row(
            kafka_topic=kafka_topic,
            kafka_partition=kafka_partition,
            kafka_offset=kafka_offset,
            kafka_timestamp=k_ts,
            event_id=raw_event_id,
            event_version=raw_version,
            reason=REJECTION_PAYLOAD_VALIDATION_FAILED,
            raw_text=raw_text,
            processing_time=proc_dt,
            batch_id=batch_id,
        )

    try:
        validated = validate_event_schema(obj)
    except Exception as exc:
        msg = str(exc)
        reason = (
            REJECTION_MISSING_REQUIRED_FIELD
            if "missing required payload" in msg.lower()
            else REJECTION_PAYLOAD_VALIDATION_FAILED
        )
        return None, _build_rejected_row(
            kafka_topic=kafka_topic,
            kafka_partition=kafka_partition,
            kafka_offset=kafka_offset,
            kafka_timestamp=k_ts,
            event_id=raw_event_id,
            event_version=raw_version,
            reason=reason,
            raw_text=raw_text,
            processing_time=proc_dt,
            batch_id=batch_id,
        )

    ref_watermark_base = max_seen_event_ts if max_seen_event_ts is not None else proc_dt
    late_cutoff = ref_watermark_base - timedelta(minutes=watermark_delay_minutes)
    is_late = parsed_ts < late_cutoff

    sanitized_payload_str = redact_sensitive_excerpt(
        json.dumps(validated.payload, sort_keys=True), max_len=4000
    )
    event_date_val: date = parsed_ts.date()

    accepted_row: dict[str, Any] = {
        "event_id": validated.event_id,
        "event_type": validated.event_type.value,
        "event_version": validated.event_version,
        "event_timestamp": parsed_ts,
        "event_date": event_date_val,
        "event_source": validated.event_source,
        "traceguard_run_id": validated.traceguard_run_id,
        "pipeline_name": validated.pipeline_name,
        "incident_id": validated.incident_id,
        "dataset_id": validated.dataset_id,
        "execution_provenance": validated.execution_provenance,
        "business_data_provenance": validated.business_data_provenance,
        "correlation_id": validated.correlation_id,
        "payload_json": sanitized_payload_str,
        "kafka_topic": str(kafka_topic),
        "kafka_partition": int(kafka_partition),
        "kafka_offset": int(kafka_offset),
        "kafka_timestamp": k_ts,
        "ingestion_timestamp": proc_dt,
        "processing_timestamp": proc_dt,
        "stream_batch_id": int(batch_id),
        "schema_validation_status": "VALID",
        "is_late_event": bool(is_late),
    }
    return accepted_row, None


def parse_kafka_microbatch_records(
    raw_rows: list[Any],
    *,
    batch_id: int,
    watermark_delay_minutes: int = 10,
    prior_max_event_ts: datetime | None = None,
    processing_time: datetime | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any], datetime | None]:
    """Parse, validate, & deduplicate one bounded micro-batch on event_id."""
    proc_dt = _parse_utc_timestamp(processing_time) or datetime.now(UTC)
    max_ts = prior_max_event_ts

    accepted_by_id: dict[str, dict[str, Any]] = {}
    rejected_by_coord: dict[tuple[str, int, int], dict[str, Any]] = {}
    intra_dups = 0
    late_count = 0
    topic_offsets: dict[str, dict[str, list[int]]] = {}

    # Sort deterministically by (topic, partition, offset) before deduplication
    def _extract(row: Any) -> dict[str, Any]:
        return row if isinstance(row, dict) else row.asDict(recursive=True)

    normalized = sorted(
        (_extract(r) for r in raw_rows),
        key=lambda d: (
            str(d.get("topic", "")),
            int(d.get("partition", 0)),
            int(d.get("offset", 0)),
        ),
    )

    for rec in normalized:
        topic = str(rec.get("topic", ""))
        part = int(rec.get("partition", 0))
        off = int(rec.get("offset", 0))
        k_ts = rec.get("timestamp")
        val = rec.get("value")

        tp = topic_offsets.setdefault(topic, {})
        part_list = tp.setdefault(str(part), [])
        part_list.append(off)

        acc, rej = parse_and_classify_kafka_record(
            val,
            kafka_topic=topic,
            kafka_partition=part,
            kafka_offset=off,
            kafka_timestamp=k_ts,
            batch_id=batch_id,
            processing_time=proc_dt,
            watermark_delay_minutes=watermark_delay_minutes,
            max_seen_event_ts=max_ts,
        )
        if rej is not None:
            rejected_by_coord[(topic, part, off)] = rej
            continue

        assert acc is not None
        ev_ts = acc["event_timestamp"]
        if max_ts is None or ev_ts > max_ts:
            max_ts = ev_ts

        eid = acc["event_id"]
        if eid in accepted_by_id:
            intra_dups += 1
        else:
            accepted_by_id[eid] = acc
            if acc["is_late_event"]:
                late_count += 1

    # Summarize per-topic/partition [min_offset, max_offset] ranges for checkpoint metadata
    offset_ranges: dict[str, dict[str, list[int]]] = {}
    for t_name, pmap in topic_offsets.items():
        offset_ranges[t_name] = {p: [min(offs), max(offs)] for p, offs in pmap.items()}

    stats = {
        "input_rows": len(normalized),
        "accepted_rows": len(accepted_by_id),
        "rejected_rows": len(rejected_by_coord),
        "intra_batch_duplicates": intra_dups,
        "late_rows": late_count,
        "offset_ranges": offset_ranges,
    }
    return list(accepted_by_id.values()), list(rejected_by_coord.values()), stats, max_ts
