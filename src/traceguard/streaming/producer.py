"""Reusable Kafka JSON producer with schema validation, retries, & delivery acks."""

from __future__ import annotations

import time
from typing import Any

from confluent_kafka import KafkaException, Producer

from traceguard.config.loader import TraceGuardConfig
from traceguard.streaming.config import build_producer_client_config
from traceguard.streaming.models import ProducerMetrics, TraceGuardEvent
from traceguard.streaming.schema_registry import validate_event_schema
from traceguard.streaming.topics import is_broker_reachable


class TraceGuardKafkaProducer:
    """Validates, serializes, and publishes TraceGuard events to Kafka with bounded retries."""

    def __init__(
        self,
        config: TraceGuardConfig,
        *,
        kafka_producer: Any | None = None,
    ) -> None:
        self.config = config
        self._custom_producer = kafka_producer
        self._producer: Any | None = kafka_producer

    def _ensure_producer(self) -> Any:
        if self._producer is None:
            self._producer = Producer(build_producer_client_config(self.config))
        return self._producer

    def publish_raw(
        self,
        *,
        topic: str,
        key: str,
        value_json: str,
        event_id: str | None = None,
        validate_json_schema: bool = True,
    ) -> tuple[bool, int, str | None]:
        """Publish pre-serialized JSON to Kafka preserving ``event_id`` across retries."""
        if validate_json_schema:
            import json

            parsed = json.loads(value_json)
            validate_event_schema(parsed)

        if self._custom_producer is None and not is_broker_reachable(self.config):
            return False, 0, "Kafka broker is OFFLINE."

        prod = self._ensure_producer()
        max_retries = self.config.streaming_config.kafka.max_retries
        backoff_s = self.config.streaming_config.kafka.retry_backoff_ms / 1000.0
        timeout_s = max(self.config.streaming_config.kafka.message_timeout_ms / 1000.0, 1.5)

        attempts = 0
        last_err: str | None = None
        for retry_idx in range(max_retries + 1):
            attempts += 1
            delivered: dict[str, Any] = {"ok": False, "err": None}

            def _on_delivery(err: Any, msg: Any, _state: dict[str, Any] = delivered) -> None:
                _ = msg
                if err is not None:
                    _state["err"] = str(err)
                else:
                    _state["ok"] = True

            try:
                prod.produce(
                    topic=topic,
                    key=key.encode("utf-8"),
                    value=value_json.encode("utf-8"),
                    headers={"event_id": (event_id or "").encode("utf-8")},
                    on_delivery=_on_delivery,
                )
                prod.flush(timeout=timeout_s)
            except (KafkaException, BufferError, OSError) as exc:
                delivered["err"] = str(exc)

            if delivered["ok"]:
                return True, attempts - 1, None
            last_err = delivered["err"] or "Delivery acknowledgement timed out."
            if retry_idx < max_retries:
                time.sleep(backoff_s * (2**retry_idx))

        return False, max(attempts - 1, 0), last_err

    def publish_event(
        self,
        event: TraceGuardEvent,
        *,
        topic: str,
        partition_key: str,
    ) -> ProducerMetrics:
        """Validate ``event`` against registered schema and publish with delivery tracking."""
        validated = validate_event_schema(event)
        t0 = time.perf_counter()
        ok, retries, err = self.publish_raw(
            topic=topic,
            key=partition_key,
            value_json=validated.model_dump_json(),
            event_id=validated.event_id,
            validate_json_schema=False,
        )
        lat_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return ProducerMetrics(
            attempted=1,
            published=1 if ok else 0,
            failed=0 if ok else 1,
            retried=retries,
            broker_available=(ok or err != "Kafka broker is OFFLINE."),
            avg_publish_latency_ms=lat_ms,
            last_error=err,
        )
