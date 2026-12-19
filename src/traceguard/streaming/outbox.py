"""Transactional SQLite outbox, idempotent processed-event log, & streaming repository."""

from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from traceguard.metadata.database import initialize_database, sqlite_connection
from traceguard.streaming.models import OutboxStatus, TraceGuardEvent


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def insert_outbox_row(
    conn: sqlite3.Connection,
    *,
    event: TraceGuardEvent,
    topic: str,
    partition_key: str,
) -> str:
    """Insert an outbox row on an existing SQLite connection (enables same-TX atomicity)."""
    existing = conn.execute(
        "SELECT outbox_id FROM streaming_outbox WHERE event_id = ?",
        (event.event_id,),
    ).fetchone()
    if existing is not None:
        return str(existing["outbox_id"])
    outbox_id = f"outb-{uuid.uuid4().hex[:12]}"
    now_iso = utc_now_iso()
    payload_json = event.model_dump_json()
    conn.execute(
        """
        INSERT INTO streaming_outbox (
            outbox_id, event_id, event_type, topic, partition_key,
            correlation_id, event_payload, event_status, created_timestamp,
            attempt_count
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING', ?, 0)
        """,
        (
            outbox_id,
            event.event_id,
            event.event_type.value,
            topic,
            partition_key,
            event.correlation_id,
            payload_json,
            now_iso,
        ),
    )
    return outbox_id


class StreamingMetadataRepository:
    """Authoritative SQLite store for outbox, processed deduplication, DLQ, windows, & archive."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        initialize_database(self.db_path)

    # ------------------------------------------------------------------
    # TRANSACTIONAL OUTBOX
    # ------------------------------------------------------------------
    def enqueue_outbox(
        self,
        *,
        event: TraceGuardEvent,
        topic: str,
        partition_key: str,
        conn: sqlite3.Connection | None = None,
    ) -> str:
        """Persist validated event to SQLite outbox idempotently preserving ``event_id``."""
        if conn is not None:
            return insert_outbox_row(
                conn, event=event, topic=topic, partition_key=partition_key
            )
        with sqlite_connection(self.db_path) as owned_conn:
            return insert_outbox_row(
                owned_conn, event=event, topic=topic, partition_key=partition_key
            )

    def list_dispatchable_outbox(
        self,
        *,
        limit: int = 100,
        max_attempts: int = 5,
    ) -> list[dict[str, Any]]:
        """Fetch PENDING or retryable FAILED outbox rows FIFO while keeping locks short."""
        sql = """
            SELECT * FROM streaming_outbox
            WHERE event_status = 'PENDING'
               OR (event_status = 'FAILED' AND attempt_count < ?)
            ORDER BY created_timestamp ASC
            LIMIT ?
        """
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, (max_attempts, limit)).fetchall()
        return [dict(r) for r in rows]

    def mark_outbox_publishing(self, outbox_id: str) -> None:
        now_iso = utc_now_iso()
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                UPDATE streaming_outbox
                SET event_status = ?, last_attempt_timestamp = ?, attempt_count = attempt_count + 1
                WHERE outbox_id = ?
                """,
                (OutboxStatus.PUBLISHING.value, now_iso, outbox_id),
            )

    def mark_outbox_published(self, outbox_id: str) -> None:
        now_iso = utc_now_iso()
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                UPDATE streaming_outbox
                SET event_status = ?, published_timestamp = ?, last_error = NULL
                WHERE outbox_id = ?
                """,
                (OutboxStatus.PUBLISHED.value, now_iso, outbox_id),
            )

    def mark_outbox_failed(self, outbox_id: str, error_message: str) -> None:
        now_iso = utc_now_iso()
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                UPDATE streaming_outbox
                SET event_status = ?, last_attempt_timestamp = ?, last_error = ?
                WHERE outbox_id = ?
                """,
                (OutboxStatus.FAILED.value, now_iso, error_message[:500], outbox_id),
            )

    def list_outbox(
        self,
        *,
        status: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM streaming_outbox"
        params: list[Any] = []
        if status:
            sql += " WHERE event_status = ?"
            params.append(status.upper())
        sql += " ORDER BY created_timestamp DESC LIMIT ?"
        params.append(limit)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        return [dict(r) for r in rows]

    def get_outbox_summary(self) -> dict[str, Any]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT event_status, COUNT(*) AS cnt FROM streaming_outbox GROUP BY event_status"
            ).fetchall()
            counts = {str(r["event_status"]): int(r["cnt"]) for r in rows}
            oldest = conn.execute(
                "SELECT MIN(created_timestamp) AS oldest_ts "
                "FROM streaming_outbox WHERE event_status IN ('PENDING', 'FAILED')"
            ).fetchone()
            retries_row = conn.execute(
                "SELECT COALESCE("
                "SUM(CASE WHEN attempt_count > 1 THEN attempt_count - 1 ELSE 0 END), 0"
                ") AS total_retries FROM streaming_outbox"
            ).fetchone()
        return {
            "pending": counts.get("PENDING", 0),
            "publishing": counts.get("PUBLISHING", 0),
            "published": counts.get("PUBLISHED", 0),
            "failed": counts.get("FAILED", 0),
            "total": sum(counts.values()),
            "oldest_pending_timestamp": oldest["oldest_ts"] if oldest else None,
            "total_retries": int(retries_row["total_retries"]) if retries_row else 0,
        }

    # ------------------------------------------------------------------
    # IDEMPOTENT CONSUMED EVENTS & DEDUPLICATION
    # ------------------------------------------------------------------
    def record_processed_event_if_new(
        self,
        *,
        event: TraceGuardEvent,
        topic: str,
        partition_id: int | None,
        kafka_offset: int | None,
        consumer_group: str,
        processing_timestamp: str,
        processing_latency_ms: float,
        is_late_event: bool,
        conn: sqlite3.Connection | None = None,
    ) -> bool:
        """Atomically record consumed event_id; returns False on redelivery duplicate."""
        sql = """
            INSERT INTO streaming_processed_events (
                event_id, event_type, event_version, topic, partition_id,
                kafka_offset, consumer_group, pipeline_name, incident_id,
                traceguard_run_id, correlation_id, execution_provenance,
                business_data_provenance, event_timestamp, processing_timestamp,
                processing_latency_ms, is_late_event, archived, payload_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
        """
        params = (
            event.event_id,
            event.event_type.value,
            event.event_version,
            topic,
            partition_id,
            kafka_offset,
            consumer_group,
            event.pipeline_name,
            event.incident_id,
            event.traceguard_run_id,
            event.correlation_id,
            event.execution_provenance,
            event.business_data_provenance,
            event.event_timestamp,
            processing_timestamp,
            processing_latency_ms,
            1 if is_late_event else 0,
            json.dumps(event.payload),
        )
        if conn is not None:
            try:
                conn.execute(sql, params)
                return True
            except sqlite3.IntegrityError:
                return False
        with sqlite_connection(self.db_path) as owned_conn:
            try:
                owned_conn.execute(sql, params)
                return True
            except sqlite3.IntegrityError:
                return False

    def list_processed_events(self, *, limit: int = 200) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM streaming_processed_events "
                "ORDER BY processing_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        results: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["payload"] = json.loads(item.get("payload_json") or "{}")
            results.append(item)
        return results

    def list_unarchived_events(self, *, limit: int = 500) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                """
                SELECT * FROM streaming_processed_events
                WHERE archived = 0
                ORDER BY event_timestamp ASC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        results: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["payload"] = json.loads(item.get("payload_json") or "{}")
            results.append(item)
        return results

    def mark_events_archived(self, event_ids: list[str]) -> None:
        if not event_ids:
            return
        with sqlite_connection(self.db_path) as conn:
            for eid in event_ids:
                conn.execute(
                    "UPDATE streaming_processed_events SET archived = 1 WHERE event_id = ?",
                    (eid,),
                )

    # ------------------------------------------------------------------
    # DEAD-LETTER QUEUE, WINDOWS, ARCHIVES & CONSUMER TELEMETRY
    # ------------------------------------------------------------------
    def record_dlq_entry(
        self,
        *,
        dlq_id: str,
        event_id: str | None,
        original_topic: str,
        raw_event: str,
        failure_reason: str,
        attempt_count: int,
        consumer_group: str,
        dlq_published_to_kafka: bool,
    ) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO streaming_dlq (
                    dlq_id, event_id, original_topic, raw_event, failure_reason,
                    attempt_count, consumer_group, dlq_published_to_kafka, created_timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    dlq_id,
                    event_id,
                    original_topic,
                    raw_event,
                    failure_reason,
                    attempt_count,
                    consumer_group,
                    1 if dlq_published_to_kafka else 0,
                    utc_now_iso(),
                ),
            )

    def list_dlq_entries(self, *, limit: int = 100) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM streaming_dlq ORDER BY created_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]

    def get_dlq_entry(self, dlq_id: str) -> dict[str, Any] | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT * FROM streaming_dlq WHERE dlq_id = ?",
                (dlq_id,),
            ).fetchone()
        return dict(row) if row else None

    def upsert_window_increment(
        self,
        *,
        window_key: str,
        window_size_minutes: int,
        window_start_utc: str,
        window_end_utc: str,
        pipeline_name: str,
        event_type: str | None = None,
        latency_ms: float | None = None,
        is_duplicate: bool = False,
        is_dlq: bool = False,
        conn: sqlite3.Connection | None = None,
    ) -> None:
        """Idempotently accumulate event-time metrics into matching tumbling window buckets."""
        now_iso = utc_now_iso()
        p_start = 1 if event_type == "PIPELINE_RUN_STARTED" else 0
        p_comp = 1 if event_type == "PIPELINE_RUN_COMPLETED" else 0
        p_fail = 1 if event_type == "PIPELINE_RUN_FAILED" else 0
        q_fail = 1 if event_type == "QUALITY_CHECK_FAILED" else 0
        anom = 1 if event_type == "ANOMALY_DETECTED" else 0
        inc = 1 if event_type == "INCIDENT_CREATED" else 0
        rec_ok = 1 if event_type == "RECOVERY_EXECUTION_COMPLETED" else 0
        rec_fail = 1 if event_type == "RECOVERY_EXECUTION_FAILED" else 0
        dup_inc = 1 if is_duplicate else 0
        dlq_inc = 1 if is_dlq else 0
        tot_inc = 0 if (is_duplicate or is_dlq) else 1

        def _apply(active_conn: sqlite3.Connection) -> None:
            existing = active_conn.execute(
                "SELECT * FROM streaming_window_metrics WHERE window_key = ?",
                (window_key,),
            ).fetchone()
            if existing is None:
                n_total = tot_inc
                n_comp = p_comp
                n_fail = p_fail
                denom = max(n_comp + n_fail, 1)
                fail_rate = round(n_fail / denom, 4) if (n_comp + n_fail) > 0 else 0.0
                avg_lat = round(float(latency_ms or 0.0), 2)
                active_conn.execute(
                    """
                    INSERT INTO streaming_window_metrics (
                        window_key, window_size_minutes, window_start_utc, window_end_utc,
                        pipeline_name, total_events, pipeline_started_count,
                        pipeline_completed_count, pipeline_failed_count, quality_failed_count,
                        anomaly_count, incident_count, recovery_completed_count,
                        recovery_failed_count, duplicate_count, dlq_count,
                        avg_latency_ms, pipeline_failure_rate, updated_timestamp
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        window_key,
                        window_size_minutes,
                        window_start_utc,
                        window_end_utc,
                        pipeline_name,
                        n_total,
                        p_start,
                        n_comp,
                        n_fail,
                        q_fail,
                        anom,
                        inc,
                        rec_ok,
                        rec_fail,
                        dup_inc,
                        dlq_inc,
                        avg_lat,
                        fail_rate,
                        now_iso,
                    ),
                )
            else:
                prev_tot = int(existing["total_events"])
                new_tot = prev_tot + tot_inc
                new_comp = int(existing["pipeline_completed_count"]) + p_comp
                new_fail = int(existing["pipeline_failed_count"]) + p_fail
                fail_rate = (
                    round(new_fail / (new_comp + new_fail), 4)
                    if (new_comp + new_fail) > 0
                    else 0.0
                )
                prev_lat = float(existing["avg_latency_ms"])
                if latency_ms is not None and tot_inc > 0 and new_tot > 0:
                    new_lat = round(((prev_lat * prev_tot) + latency_ms) / new_tot, 2)
                else:
                    new_lat = prev_lat
                active_conn.execute(
                    """
                    UPDATE streaming_window_metrics
                    SET total_events = ?,
                        pipeline_started_count = pipeline_started_count + ?,
                        pipeline_completed_count = ?,
                        pipeline_failed_count = ?,
                        quality_failed_count = quality_failed_count + ?,
                        anomaly_count = anomaly_count + ?,
                        incident_count = incident_count + ?,
                        recovery_completed_count = recovery_completed_count + ?,
                        recovery_failed_count = recovery_failed_count + ?,
                        duplicate_count = duplicate_count + ?,
                        dlq_count = dlq_count + ?,
                        avg_latency_ms = ?,
                        pipeline_failure_rate = ?,
                        updated_timestamp = ?
                    WHERE window_key = ?
                    """,
                    (
                        new_tot,
                        p_start,
                        new_comp,
                        new_fail,
                        q_fail,
                        anom,
                        inc,
                        rec_ok,
                        rec_fail,
                        dup_inc,
                        dlq_inc,
                        new_lat,
                        fail_rate,
                        now_iso,
                        window_key,
                    ),
                )

        if conn is not None:
            _apply(conn)
            return
        with sqlite_connection(self.db_path) as owned_conn:
            _apply(owned_conn)

    def list_window_metrics(
        self,
        *,
        window_size_minutes: int | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM streaming_window_metrics"
        params: list[Any] = []
        if window_size_minutes is not None:
            sql += " WHERE window_size_minutes = ?"
            params.append(window_size_minutes)
        sql += " ORDER BY window_end_utc DESC LIMIT ?"
        params.append(limit)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        return [dict(r) for r in rows]

    def record_archive_batch(
        self,
        *,
        batch_id: str,
        event_type: str,
        event_date: str,
        file_path: str,
        record_count: int,
        min_ts: str | None,
        max_ts: str | None,
    ) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO streaming_archive_batches (
                    batch_id, event_type, event_date, file_path,
                    record_count, min_event_timestamp, max_event_timestamp, created_timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    batch_id,
                    event_type,
                    event_date,
                    file_path,
                    record_count,
                    min_ts,
                    max_ts,
                    utc_now_iso(),
                ),
            )

    def list_archive_batches(self, *, limit: int = 200) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM streaming_archive_batches ORDER BY created_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]

    def record_consumer_run(
        self,
        *,
        consumer_run_id: str,
        consumer_group: str,
        status: str,
        processed_count: int,
        duplicate_count: int,
        failed_count: int,
        dlq_routed_count: int,
        max_lag_estimate: int | None,
        avg_latency_ms: float,
        started_timestamp: str,
    ) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO streaming_consumer_metrics (
                    consumer_run_id, consumer_group, status, processed_count,
                    duplicate_count, failed_count, dlq_routed_count, max_lag_estimate,
                    avg_latency_ms, started_timestamp, updated_timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(consumer_run_id) DO UPDATE SET
                    status = excluded.status,
                    processed_count = excluded.processed_count,
                    duplicate_count = excluded.duplicate_count,
                    failed_count = excluded.failed_count,
                    dlq_routed_count = excluded.dlq_routed_count,
                    max_lag_estimate = excluded.max_lag_estimate,
                    avg_latency_ms = excluded.avg_latency_ms,
                    updated_timestamp = excluded.updated_timestamp
                """,
                (
                    consumer_run_id,
                    consumer_group,
                    status,
                    processed_count,
                    duplicate_count,
                    failed_count,
                    dlq_routed_count,
                    max_lag_estimate,
                    avg_latency_ms,
                    started_timestamp,
                    utc_now_iso(),
                ),
            )

    def list_consumer_runs(self, *, limit: int = 50) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM streaming_consumer_metrics ORDER BY updated_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]
