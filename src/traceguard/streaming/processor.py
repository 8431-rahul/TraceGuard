"""Stream processor calculating event-time vs processing-time latency & windowed metrics."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from traceguard.config.loader import TraceGuardConfig
from traceguard.metadata.database import sqlite_connection
from traceguard.streaming.models import TraceGuardEvent
from traceguard.streaming.outbox import StreamingMetadataRepository


@dataclass(frozen=True)
class ProcessedEventResult:
    """Result returned after idempotent processing & window aggregation of one event."""

    event_id: str
    is_duplicate: bool
    is_late_event: bool
    latency_ms: float
    windows_updated: int


def parse_utc_timestamp(ts_str: str) -> datetime:
    """Parse an ISO-8601 timestamp string cleanly into timezone-aware UTC."""
    normalized = ts_str.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def floor_tumbling_window(dt: datetime, size_minutes: int) -> tuple[datetime, datetime]:
    """Return ``(window_start_utc, window_end_utc)`` for an event-time tumbling window."""
    utc_dt = dt.astimezone(UTC)
    bucket_seconds = max(size_minutes, 1) * 60
    epoch_seconds = int(utc_dt.timestamp())
    floored_epoch = (epoch_seconds // bucket_seconds) * bucket_seconds
    start_dt = datetime.fromtimestamp(floored_epoch, tz=UTC)
    end_dt = start_dt + timedelta(minutes=max(size_minutes, 1))
    return start_dt, end_dt


class StreamProcessor:
    """Computes observational event-time tumbling windows & latency metrics.

    Monitoring metrics produced here are purely observational and never trigger
    automated recovery actions on their own.
    """

    def __init__(
        self,
        config: TraceGuardConfig,
        repo: StreamingMetadataRepository | None = None,
    ) -> None:
        self.config = config
        self.repo = repo or StreamingMetadataRepository(config.storage.metadata_db)
        self._max_event_watermark: datetime | None = None

    def _window_key(self, size_min: int, start_dt: datetime, pipeline_name: str) -> str:
        return f"w{size_min}m::{start_dt.isoformat()}::{pipeline_name}"

    def process_event(
        self,
        event: TraceGuardEvent,
        *,
        topic: str,
        partition_id: int | None,
        kafka_offset: int | None,
        consumer_group: str,
        processing_time_utc: datetime | None = None,
    ) -> ProcessedEventResult:
        """Persist event idempotently and update event-time tumbling window counters."""
        proc_dt = processing_time_utc or datetime.now(UTC)
        try:
            event_dt = parse_utc_timestamp(event.event_timestamp)
        except Exception:
            event_dt = proc_dt

        latency_ms = round(max(0.0, (proc_dt - event_dt).total_seconds() * 1000.0), 2)
        late_cutoff = timedelta(
            minutes=max(self.config.streaming_config.processor.max_late_arrival_minutes, 1)
        )
        # Flag late arrival relative either to processing wall-clock lag or watermark advancement
        is_late = (proc_dt - event_dt) > late_cutoff
        if (
            self._max_event_watermark is not None
            and (self._max_event_watermark - event_dt) > late_cutoff
        ):
            is_late = True
        if self._max_event_watermark is None or event_dt > self._max_event_watermark:
            self._max_event_watermark = event_dt

        scopes = ["ALL"]
        if event.pipeline_name:
            scopes.append(event.pipeline_name)

        windows_updated = 0
        with sqlite_connection(self.repo.db_path) as conn:
            is_new = self.repo.record_processed_event_if_new(
                event=event,
                topic=topic,
                partition_id=partition_id,
                kafka_offset=kafka_offset,
                consumer_group=consumer_group,
                processing_timestamp=proc_dt.isoformat(),
                processing_latency_ms=latency_ms,
                is_late_event=is_late,
                conn=conn,
            )

            for size_min in self.config.streaming_config.processor.window_minutes:
                start_dt, end_dt = floor_tumbling_window(event_dt, size_min)
                start_iso = start_dt.isoformat()
                end_iso = end_dt.isoformat()
                for scope_name in scopes:
                    w_key = self._window_key(size_min, start_dt, scope_name)
                    self.repo.upsert_window_increment(
                        window_key=w_key,
                        window_size_minutes=size_min,
                        window_start_utc=start_iso,
                        window_end_utc=end_iso,
                        pipeline_name=scope_name,
                        event_type=event.event_type.value if is_new else None,
                        latency_ms=latency_ms if is_new else None,
                        is_duplicate=not is_new,
                        is_dlq=False,
                        conn=conn,
                    )
                    windows_updated += 1

        return ProcessedEventResult(
            event_id=event.event_id,
            is_duplicate=not is_new,
            is_late_event=is_late,
            latency_ms=latency_ms,
            windows_updated=windows_updated,
        )

    def record_dlq_window_metric(
        self,
        *,
        pipeline_name: str,
        event_timestamp: str | None = None,
    ) -> None:
        """Increment observational DLQ counter in matching event-time windows."""
        now_dt = datetime.now(UTC)
        if event_timestamp:
            try:
                event_dt = parse_utc_timestamp(event_timestamp)
            except Exception:
                event_dt = now_dt
        else:
            event_dt = now_dt

        scopes = ["ALL"]
        if pipeline_name and pipeline_name != "ALL":
            scopes.append(pipeline_name)

        for size_min in self.config.streaming_config.processor.window_minutes:
            start_dt, end_dt = floor_tumbling_window(event_dt, size_min)
            for scope_name in scopes:
                w_key = self._window_key(size_min, start_dt, scope_name)
                self.repo.upsert_window_increment(
                    window_key=w_key,
                    window_size_minutes=size_min,
                    window_start_utc=start_dt.isoformat(),
                    window_end_utc=end_dt.isoformat(),
                    pipeline_name=scope_name,
                    event_type=None,
                    latency_ms=None,
                    is_duplicate=False,
                    is_dlq=True,
                )
