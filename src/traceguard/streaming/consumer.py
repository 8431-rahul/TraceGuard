"""Idempotent Kafka consumer with manual offset commits, deduplication, & DLQ routing."""

from __future__ import annotations

import json
import signal
import time
import uuid
from collections.abc import Callable
from typing import Any

from confluent_kafka import Consumer, TopicPartition

from traceguard.config.loader import TraceGuardConfig
from traceguard.streaming.config import (
    build_consumer_client_config,
    list_configured_topic_specs,
)
from traceguard.streaming.dead_letter import DeadLetterService
from traceguard.streaming.models import ConsumerRunResult, TraceGuardEvent
from traceguard.streaming.outbox import StreamingMetadataRepository, utc_now_iso
from traceguard.streaming.processor import StreamProcessor
from traceguard.streaming.schema_registry import validate_event_schema
from traceguard.streaming.topics import is_broker_reachable


class TraceGuardKafkaConsumer:
    """At-least-once consumer guaranteeing idempotent SQLite persistence before commit."""

    def __init__(
        self,
        config: TraceGuardConfig,
        *,
        repo: StreamingMetadataRepository | None = None,
        processor: StreamProcessor | None = None,
        dlq_service: DeadLetterService | None = None,
        kafka_consumer: Any | None = None,
    ) -> None:
        self.config = config
        self.repo = repo or StreamingMetadataRepository(config.storage.metadata_db)
        self.processor = processor or StreamProcessor(config, self.repo)
        self.dlq = dlq_service or DeadLetterService(config, repo=self.repo)
        self._custom_consumer = kafka_consumer
        self._stop_requested = False

    def request_shutdown(self, *_args: Any) -> None:
        self._stop_requested = True

    def _compute_max_lag(self, consumer: Any) -> int | None:
        try:
            assigned = consumer.assignment()
            if not assigned:
                return 0
            committed = consumer.committed(assigned, timeout=1.5)
            max_lag = 0
            for tp in committed:
                _, high = consumer.get_watermark_offsets(tp, timeout=1.5, cached=False)
                if high >= 0 and tp.offset >= 0:
                    max_lag += max(0, high - tp.offset)
            return max_lag
        except Exception:
            return None

    def process_raw_message(
        self,
        *,
        topic: str,
        raw_value: bytes | str | None,
        partition_id: int | None,
        offset: int | None,
        consumer_group: str,
        inject_handler: Callable[[TraceGuardEvent], None] | None = None,
    ) -> tuple[bool, bool, bool, float]:
        """Process one message with retries and DLQ routing.

        Returns ``(committed_ok, is_duplicate, sent_to_dlq, latency_ms)``.
        """
        raw_str = (
            raw_value.decode("utf-8", errors="replace")
            if isinstance(raw_value, (bytes, bytearray))
            else str(raw_value or "")
        )
        try:
            decoded = json.loads(raw_str)
            event = validate_event_schema(decoded)
        except Exception as exc:
            self.dlq.send_to_dlq(
                original_topic=topic,
                raw_event=raw_str,
                failure_reason=f"Permanent schema/JSON error: {exc}",
                attempt_count=1,
                consumer_group=consumer_group,
            )
            self.processor.record_dlq_window_metric(pipeline_name="UNKNOWN")
            return True, False, True, 0.0

        max_retries = self.config.streaming_config.consumer.max_processing_retries
        last_err: Exception | None = None
        for attempt in range(1, max_retries + 2):
            try:
                if inject_handler is not None:
                    inject_handler(event)
                res = self.processor.process_event(
                    event,
                    topic=topic,
                    partition_id=partition_id,
                    kafka_offset=offset,
                    consumer_group=consumer_group,
                )
                return True, res.is_duplicate, False, res.latency_ms
            except Exception as exc:
                last_err = exc
                if attempt > max_retries:
                    break

        self.dlq.send_to_dlq(
            original_topic=topic,
            raw_event=raw_str,
            failure_reason=f"Processing failed after {max_retries + 1} attempts: {last_err}",
            attempt_count=max_retries + 1,
            consumer_group=consumer_group,
            event_id=event.event_id,
        )
        self.processor.record_dlq_window_metric(
            pipeline_name=event.pipeline_name or "UNKNOWN",
            event_timestamp=event.event_timestamp,
        )
        return True, False, True, 0.0

    def consume_batch(
        self,
        *,
        group_id: str | None = None,
        topics: list[str] | None = None,
        max_messages: int | None = None,
        poll_timeout_seconds: float | None = None,
        max_duration_seconds: float | None = None,
        install_signal_handlers: bool = False,
        inject_handler: Callable[[TraceGuardEvent], None] | None = None,
    ) -> ConsumerRunResult:
        """Consume up to ``max_messages`` safely committing offsets only after SQLite persist."""
        c_cfg = self.config.streaming_config.consumer
        target_group = group_id or self.config.streaming_config.kafka.consumer_group
        run_id = f"crun-{uuid.uuid4().hex[:10]}"
        started_ts = utc_now_iso()

        if self._custom_consumer is None and not is_broker_reachable(self.config):
            return ConsumerRunResult(
                consumer_run_id=run_id,
                consumer_group=target_group,
                status="OFFLINE",
                message="Kafka broker is OFFLINE; consumer did not connect.",
            )

        topic_list = topics or [
            sp.name
            for sp in list_configured_topic_specs(self.config.streaming_config.topics)
            if sp.name != self.config.streaming_config.topics.dlq.name
        ]
        limit = max_messages if max_messages is not None else c_cfg.max_messages_per_run
        poll_timeout = (
            poll_timeout_seconds
            if poll_timeout_seconds is not None
            else c_cfg.poll_timeout_seconds
        )

        prev_sigint = None
        if install_signal_handlers:
            try:
                prev_sigint = signal.getsignal(signal.SIGINT)
                signal.signal(signal.SIGINT, self.request_shutdown)
            except Exception:
                prev_sigint = None

        consumer = self._custom_consumer or Consumer(
            build_consumer_client_config(self.config, group_id=target_group)
        )
        polled = 0
        processed = 0
        duplicates = 0
        failed = 0
        dlq_routed = 0
        latencies: list[float] = []
        idle_polls = 0
        latest_tps: dict[tuple[str, int], TopicPartition] = {}
        status = "COMPLETED"
        msg_note = "Batch consumed with manual post-persistence offset commits."

        try:
            t_start = time.perf_counter()
            consumer.subscribe(topic_list)
            while not self._stop_requested and polled < limit:
                if (
                    max_duration_seconds is not None
                    and (time.perf_counter() - t_start) >= max_duration_seconds
                ):
                    break
                msg = consumer.poll(timeout=poll_timeout)
                if msg is None:
                    idle_polls += 1
                    idle_limit = 4 if (polled > 0 or self._custom_consumer is not None) else 12
                    if idle_polls >= idle_limit:
                        break
                    continue
                idle_polls = 0
                if msg.error():
                    err_str = str(msg.error())
                    if "PARTITION_EOF" in err_str:
                        continue
                    failed += 1
                    msg_note = f"Kafka poll error: {err_str}"
                    continue

                polled += 1
                ok, is_dup, sent_dlq, lat_ms = self.process_raw_message(
                    topic=str(msg.topic()),
                    raw_value=msg.value(),
                    partition_id=int(msg.partition()),
                    offset=int(msg.offset()),
                    consumer_group=target_group,
                    inject_handler=inject_handler,
                )
                if ok:
                    if sent_dlq:
                        dlq_routed += 1
                        failed += 1
                    elif is_dup:
                        duplicates += 1
                    else:
                        processed += 1
                        latencies.append(lat_ms)
                    # Commit offset explicitly AFTER successful SQLite persistence/DLQ routing
                    tp = TopicPartition(msg.topic(), msg.partition(), int(msg.offset()) + 1)
                    if self._custom_consumer is not None:
                        consumer.commit(offsets=[tp], asynchronous=False)
                    else:
                        latest_tps[(str(msg.topic()), int(msg.partition()))] = tp
                        consumer.commit(offsets=[tp], asynchronous=True)

            if self._custom_consumer is None and latest_tps:
                consumer.commit(offsets=list(latest_tps.values()), asynchronous=False)
            max_lag = self._compute_max_lag(consumer)
        except Exception as exc:
            status = "ERROR"
            msg_note = f"Consumer error: {exc}"
            max_lag = None
        finally:
            try:
                consumer.close()
            except Exception:
                pass
            if install_signal_handlers and prev_sigint is not None:
                try:
                    signal.signal(signal.SIGINT, prev_sigint)
                except Exception:
                    pass

        elapsed_s = max(time.perf_counter() - t_start, 0.001)
        avg_lat = round(sum(latencies) / len(latencies), 2) if latencies else 0.0
        tput = round((processed + duplicates + dlq_routed) / elapsed_s, 2)
        self.repo.record_consumer_run(
            consumer_run_id=run_id,
            consumer_group=target_group,
            status=status,
            processed_count=processed,
            duplicate_count=duplicates,
            failed_count=failed,
            dlq_routed_count=dlq_routed,
            max_lag_estimate=max_lag,
            avg_latency_ms=avg_lat,
            started_timestamp=started_ts,
        )
        return ConsumerRunResult(
            consumer_run_id=run_id,
            consumer_group=target_group,
            status=status,
            polled_count=polled,
            processed_count=processed,
            duplicate_count=duplicates,
            failed_count=failed,
            dlq_routed_count=dlq_routed,
            max_lag_estimate=max_lag,
            avg_latency_ms=avg_lat,
            throughput_events_per_sec=tput,
            duration_seconds=round(elapsed_s, 3),
            message=msg_note,
        )
