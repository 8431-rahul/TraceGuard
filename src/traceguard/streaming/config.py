"""Kafka client & Compose configuration helpers cleanly isolating localhost settings."""

from __future__ import annotations

from pathlib import Path

from traceguard.config.loader import TraceGuardConfig
from traceguard.config.models import StreamingTopicsConfig, TopicDefinitionConfig


def build_producer_client_config(config: TraceGuardConfig) -> dict[str, object]:
    """Return bounded librdkafka Producer settings suitable for a 16 GB laptop."""
    k = config.streaming_config.kafka
    return {
        "bootstrap.servers": k.bootstrap_servers,
        "client.id": k.client_id,
        "acks": k.acks,
        "enable.idempotence": k.enable_idempotence,
        "retries": k.max_retries,
        "retry.backoff.ms": k.retry_backoff_ms,
        "request.timeout.ms": k.request_timeout_ms,
        "message.timeout.ms": k.message_timeout_ms,
        "queue.buffering.max.messages": k.bounded_queue_max_messages,
        "socket.timeout.ms": max(k.broker_probe_timeout_ms * 4, 1500),
    }


def build_consumer_client_config(
    config: TraceGuardConfig,
    *,
    group_id: str | None = None,
) -> dict[str, object]:
    """Return manual-commit librdkafka Consumer settings enforcing at-least-once semantics."""
    k = config.streaming_config.kafka
    c = config.streaming_config.consumer
    return {
        "bootstrap.servers": k.bootstrap_servers,
        "group.id": group_id or k.consumer_group,
        "client.id": f"{k.client_id}-consumer",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": c.session_timeout_ms,
    }


def build_admin_client_config(config: TraceGuardConfig) -> dict[str, object]:
    k = config.streaming_config.kafka
    return {
        "bootstrap.servers": k.bootstrap_servers,
        "socket.timeout.ms": max(k.broker_probe_timeout_ms * 4, 1500),
    }


def list_configured_topic_specs(topics: StreamingTopicsConfig) -> list[TopicDefinitionConfig]:
    """Return all configured Kafka topic specifications."""
    return [
        topics.pipeline_events,
        topics.quality_events,
        topics.anomaly_events,
        topics.incident_events,
        topics.lineage_events,
        topics.recovery_events,
        topics.dlq,
    ]


def compose_file_path(config: TraceGuardConfig) -> Path:
    p = Path(config.streaming_config.kafka.compose_file)
    return p if p.is_absolute() else (config.project_root / p)
