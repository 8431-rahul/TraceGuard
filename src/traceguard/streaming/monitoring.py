"""Streaming health monitor & deterministic local event stream simulator."""

from __future__ import annotations

import json
import random
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.streaming.archive import EventArchiveService
from traceguard.streaming.consumer import TraceGuardKafkaConsumer
from traceguard.streaming.dead_letter import DeadLetterService
from traceguard.streaming.dispatcher import OutboxDispatcher
from traceguard.streaming.models import EventType, TraceGuardEvent
from traceguard.streaming.outbox import StreamingMetadataRepository
from traceguard.streaming.processor import StreamProcessor
from traceguard.streaming.schema_registry import resolve_topic_and_key, validate_event_schema
from traceguard.streaming.topics import TopicAdminService, is_broker_reachable


class StreamingMonitorService:
    """Aggregates live/simulated streaming metrics from SQLite & Kafka admin metadata."""

    def __init__(
        self,
        config: TraceGuardConfig,
        *,
        repo: StreamingMetadataRepository | None = None,
    ) -> None:
        self.config = config
        self.repo = repo or StreamingMetadataRepository(config.storage.metadata_db)
        self.topics = TopicAdminService(config)
        self.archive = EventArchiveService(config, repo=self.repo)

    def get_dashboard_snapshot(self) -> dict[str, Any]:
        broker = self.topics.get_broker_status()
        outbox_summary = self.repo.get_outbox_summary()
        outbox_rows = self.repo.list_outbox(limit=100)
        dlq_rows = self.repo.list_dlq_entries(limit=100)
        windows_1m = self.repo.list_window_metrics(window_size_minutes=1, limit=50)
        windows_5m = self.repo.list_window_metrics(window_size_minutes=5, limit=50)
        windows_10m = self.repo.list_window_metrics(window_size_minutes=10, limit=50)
        processed_rows = self.repo.list_processed_events(limit=100)
        consumer_runs = self.repo.list_consumer_runs(limit=30)
        archive_stats = self.archive.get_archive_stats()

        all_latencies = [
            float(r.get("processing_latency_ms") or 0.0) for r in processed_rows if r
        ]
        avg_lat_ms = (
            round(sum(all_latencies) / len(all_latencies), 2) if all_latencies else 0.0
        )
        max_lag = max(
            (
                int(c.get("max_lag_estimate") or 0)
                for c in consumer_runs
                if c.get("max_lag_estimate") is not None
            ),
            default=None,
        )
        total_processed = len(processed_rows)
        late_count = sum(1 for r in processed_rows if int(r.get("is_late_event") or 0) == 1)

        return {
            "broker_status": broker.model_dump(),
            "topics": self.topics.list_topics(),
            "outbox_summary": outbox_summary,
            "outbox_rows": outbox_rows,
            "dlq_rows": dlq_rows,
            "dlq_count": len(dlq_rows),
            "windows_1m": windows_1m,
            "windows_5m": windows_5m,
            "windows_10m": windows_10m,
            "processed_events": processed_rows,
            "consumer_runs": consumer_runs,
            "archive_stats": archive_stats,
            "avg_latency_ms": avg_lat_ms,
            "max_lag_estimate": max_lag,
            "recent_processed_sample": total_processed,
            "late_events_in_sample": late_count,
        }


class StreamingSimulator:
    """Deterministic operational stream simulator keeping Phase 1 business tables untouched."""

    def __init__(
        self,
        config: TraceGuardConfig,
        *,
        repo: StreamingMetadataRepository | None = None,
    ) -> None:
        self.config = config
        self.repo = repo or StreamingMetadataRepository(config.storage.metadata_db)
        self.processor = StreamProcessor(config, self.repo)
        self.dlq = DeadLetterService(config, repo=self.repo)
        self.archive = EventArchiveService(config, repo=self.repo)

    def _build_scenario_event(
        self,
        *,
        idx: int,
        rng: random.Random,
        base_time: datetime,
        late_event: bool = False,
    ) -> TraceGuardEvent:
        pipelines = ["customers_ingestion", "orders_ingestion", "daily_revenue_mart"]
        pipeline = pipelines[idx % len(pipelines)]
        run_id = f"sim-run-{uuid.uuid5(uuid.NAMESPACE_DNS, f'tg-sim-{idx}').hex[:10]}"
        corr_id = f"sim-corr-{idx // 3:04d}"
        inc_id = f"sim-inc-{idx:04d}"

        if late_event:
            lag_min = self.config.streaming_config.processor.max_late_arrival_minutes + 15
            ts = (base_time - timedelta(minutes=lag_min)).isoformat()
        else:
            ts = (base_time - timedelta(seconds=max(0, (idx % 120)))).isoformat()

        choice = idx % 8
        if choice == 0:
            etype = EventType.PIPELINE_RUN_STARTED
            payload = {"pipeline_name": pipeline, "simulated": True}
        elif choice == 1:
            etype = EventType.PIPELINE_RUN_COMPLETED
            payload = {
                "execution_status": "SUCCESS",
                "records_read": rng.randint(4500, 30500),
                "records_written": rng.randint(4400, 30000),
                "simulated": True,
            }
        elif choice == 2:
            etype = EventType.PIPELINE_RUN_FAILED
            payload = {
                "error_message": "Simulated downstream schema validation breach",
                "simulated": True,
            }
        elif choice == 3:
            etype = EventType.QUALITY_CHECK_FAILED
            payload = {
                "dataset_name": pipeline,
                "failed_checks": ["duplicate_rate_threshold"],
                "simulated": True,
            }
        elif choice == 4:
            etype = EventType.ANOMALY_DETECTED
            payload = {
                "anomaly_id": f"sim-anom-{idx}",
                "detector_name": "isolation_forest",
                "severity": "MEDIUM",
                "simulated": True,
            }
        elif choice == 5:
            etype = EventType.INCIDENT_CREATED
            payload = {
                "incident_id": inc_id,
                "incident_type": "QUALITY_FAILURE",
                "severity": "HIGH",
                "simulated": True,
            }
        elif choice == 6:
            etype = EventType.DATASET_VERSION_CREATED
            payload = {
                "dataset_id": f"silver.{pipeline.split('_')[0]}",
                "dataset_version_id": f"sim-ver-{idx}",
                "version_status": "VALID",
                "simulated": True,
            }
        else:
            etype = EventType.RECOVERY_EXECUTION_COMPLETED
            payload = {
                "execution_id": f"sim-exec-{idx}",
                "plan_id": f"sim-plan-{idx}",
                "reconciliation_status": "PASSED",
                "simulated": True,
            }

        return TraceGuardEvent(
            event_type=etype,
            event_timestamp=ts,
            event_source="traceguard.streaming.simulator",
            traceguard_run_id=run_id,
            pipeline_name=pipeline,
            incident_id=inc_id if choice in {4, 5, 7} else None,
            dataset_id=f"silver.{pipeline.split('_')[0]}" if choice == 6 else None,
            execution_provenance="SIMULATED_TELEMETRY",
            business_data_provenance="SYNTHETIC_DEMO",
            correlation_id=corr_id,
            payload=payload,
        )

    def run_simulation(
        self,
        *,
        event_count: int = 30,
        rate_per_second: int = 50,
        seed: int = 42,
        include_duplicates: bool = True,
        include_late_events: bool = True,
        include_poison_dlq: bool = True,
        dispatch_and_consume_if_online: bool = True,
        run_archive: bool = True,
    ) -> dict[str, Any]:
        """Generate simulated operational stream traffic into outbox (and Kafka if online)."""
        rng = random.Random(seed)
        now_dt = datetime.now(UTC)
        sleep_s = 1.0 / max(rate_per_second, 1)

        generated_events: list[tuple[TraceGuardEvent, str, str]] = []
        for idx in range(event_count):
            is_late = include_late_events and (idx % 10 == 9)
            ev = self._build_scenario_event(
                idx=idx,
                rng=rng,
                base_time=now_dt,
                late_event=is_late,
            )
            validated = validate_event_schema(ev)
            topic, key = resolve_topic_and_key(validated, self.config)
            self.repo.enqueue_outbox(event=validated, topic=topic, partition_key=key)
            generated_events.append((validated, topic, key))
            if rate_per_second <= 100 and idx + 1 < event_count:
                time.sleep(min(sleep_s, 0.02))

        broker_online = is_broker_reachable(self.config)
        transport_mode = (
            "KAFKA_LOCAL"
            if (broker_online and dispatch_and_consume_if_online)
            else "SQLITE_LOCAL_SIMULATION"
        )

        dlq_injected = 0
        dup_injected = 0
        consumed_ok = 0

        if broker_online and dispatch_and_consume_if_online:
            dispatcher = OutboxDispatcher(self.config, repo=self.repo)
            dispatcher.dispatch_pending(batch_size=max(event_count + 20, 100))
            consumer = TraceGuardKafkaConsumer(
                self.config, repo=self.repo, processor=self.processor, dlq_service=self.dlq
            )
            c_res = consumer.consume_batch(
                max_messages=event_count + 20, max_duration_seconds=10.0
            )
            consumed_ok = c_res.processed_count
            dlq_injected = c_res.dlq_routed_count
            dup_injected = c_res.duplicate_count
        else:
            # Offline simulated consumer loop directly feeds the identical StreamProcessor & DLQ
            consumer = TraceGuardKafkaConsumer(
                self.config, repo=self.repo, processor=self.processor, dlq_service=self.dlq
            )
            for offset_idx, (ev, topic, _key) in enumerate(generated_events):
                _, is_dup, is_dlq, _ = consumer.process_raw_message(
                    topic=topic,
                    raw_value=ev.model_dump_json(),
                    partition_id=0,
                    offset=offset_idx,
                    consumer_group="traceguard-simulator-local",
                )
                if is_dup:
                    dup_injected += 1
                elif not is_dlq:
                    consumed_ok += 1

        # Inject controlled duplicate delivery & poison DLQ test records cleanly
        if include_duplicates and generated_events:
            dup_ev, dup_topic, _ = generated_events[0]
            res_dup = self.processor.process_event(
                dup_ev,
                topic=dup_topic,
                partition_id=0,
                kafka_offset=9999,
                consumer_group="traceguard-simulator-local",
            )
            if res_dup.is_duplicate:
                dup_injected += 1

        if include_poison_dlq:
            poison_raw = json.dumps(
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "PIPELINE_RUN_COMPLETED",
                    "event_timestamp": now_dt.isoformat(),
                    "event_source": "traceguard.streaming.simulator",
                    "correlation_id": "sim-poison-01",
                    "payload": {"email": "blocked-pii@example.com"},
                }
            )
            dlq_consumer = TraceGuardKafkaConsumer(
                self.config, repo=self.repo, processor=self.processor, dlq_service=self.dlq
            )
            _, _, sent_dlq, _ = dlq_consumer.process_raw_message(
                topic=self.config.streaming_config.topics.pipeline_events.name,
                raw_value=poison_raw,
                partition_id=0,
                offset=10000,
                consumer_group="traceguard-simulator-local",
            )
            if sent_dlq:
                dlq_injected += 1

        archive_res: dict[str, Any] = {"archived_count": 0}
        if run_archive:
            archive_res = self.archive.archive_pending_events(
                max_records=max(event_count + 10, 100)
            )

        return {
            "status": "COMPLETED",
            "transport_mode": transport_mode,
            "broker_online": broker_online,
            "events_generated": len(generated_events),
            "events_consumed_unique": consumed_ok,
            "duplicates_suppressed": dup_injected,
            "dlq_routed": dlq_injected,
            "archived_count": archive_res.get("archived_count", 0),
            "rate_per_second": rate_per_second,
            "execution_provenance": "SIMULATED_TELEMETRY",
            "business_data_provenance": "SYNTHETIC_DEMO",
        }
