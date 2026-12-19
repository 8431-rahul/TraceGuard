"""Transactional outbox dispatcher publishing PENDING/retryable events to Kafka."""

from __future__ import annotations

import time

from traceguard.config.loader import TraceGuardConfig
from traceguard.streaming.models import ProducerMetrics
from traceguard.streaming.outbox import StreamingMetadataRepository
from traceguard.streaming.producer import TraceGuardKafkaProducer
from traceguard.streaming.topics import is_broker_reachable


class OutboxDispatcher:
    """Drains persisted SQLite outbox rows to Kafka without dropping events on outage."""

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

    def dispatch_pending(self, *, batch_size: int | None = None) -> ProducerMetrics:
        """Publish pending outbox events to Kafka, retaining FAILED/PENDING on outage."""
        out_cfg = self.config.streaming_config.outbox
        limit = batch_size or out_cfg.dispatch_batch_size
        rows = self.repo.list_dispatchable_outbox(
            limit=limit,
            max_attempts=out_cfg.max_dispatch_attempts,
        )
        broker_ok = (
            self.producer._custom_producer is not None or is_broker_reachable(self.config)
        )
        if not rows:
            return ProducerMetrics(broker_available=broker_ok)

        if not broker_ok:
            return ProducerMetrics(
                attempted=0,
                published=0,
                failed=0,
                broker_available=False,
                last_error="Kafka broker is OFFLINE; outbox events remain safely PENDING.",
            )

        t0 = time.perf_counter()
        attempted = 0
        published = 0
        failed = 0
        retried = 0
        last_err: str | None = None

        for row in rows:
            outbox_id = str(row["outbox_id"])
            attempted += 1
            self.repo.mark_outbox_publishing(outbox_id)
            ok, r_cnt, err = self.producer.publish_raw(
                topic=str(row["topic"]),
                key=str(row["partition_key"]),
                value_json=str(row["event_payload"]),
                event_id=str(row["event_id"]),
                validate_json_schema=True,
            )
            retried += r_cnt
            if ok:
                self.repo.mark_outbox_published(outbox_id)
                published += 1
            else:
                self.repo.mark_outbox_failed(outbox_id, err or "Unknown Kafka publish error")
                failed += 1
                last_err = err

        avg_ms = round(((time.perf_counter() - t0) * 1000.0) / max(attempted, 1), 2)
        return ProducerMetrics(
            attempted=attempted,
            published=published,
            failed=failed,
            retried=retried,
            broker_available=True,
            avg_publish_latency_ms=avg_ms,
            last_error=last_err,
        )
