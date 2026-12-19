"""Event-time 1-minute watermarked aggregations & SQLite streaming telemetry store."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from traceguard.config.loader import TraceGuardConfig
from traceguard.metadata.database import initialize_database, sqlite_connection
from traceguard.spark_engine.streaming_schema import RAW_EVENT_ENVELOPE_STRUCT


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def build_event_time_metrics_stream(
    raw_kafka_df: DataFrame,
    config: TraceGuardConfig,
) -> DataFrame:
    """Build watermarked 1-minute event-time streaming aggregation DataFrame."""
    wm_mins = config.spark_config.streaming.watermark_delay_minutes

    parsed_df = (
        raw_kafka_df.selectExpr("CAST(value AS STRING) AS json_str")
        .select(F.from_json(F.col("json_str"), RAW_EVENT_ENVELOPE_STRUCT).alias("ev"))
        .select(
            F.col("ev.event_id").alias("event_id"),
            F.col("ev.event_type").alias("event_type"),
            F.col("ev.event_version").alias("event_version"),
            F.to_timestamp(F.col("ev.event_timestamp")).alias("event_timestamp"),
            F.coalesce(F.col("ev.pipeline_name"), F.lit("SYSTEM")).alias("pipeline_name"),
        )
        .filter(
            F.col("event_id").isNotNull()
            & F.col("event_type").isNotNull()
            & F.col("event_timestamp").isNotNull()
            & (F.col("event_version") == F.lit("1.0"))
        )
    )

    watermarked = parsed_df.withWatermark("event_timestamp", f"{wm_mins} minutes")
    agg_df = (
        watermarked.groupBy(
            F.window(F.col("event_timestamp"), "1 minute").alias("w"),
            F.col("pipeline_name"),
            F.col("event_type"),
        )
        .agg(
            F.count("*").cast("long").alias("event_count"),
            F.sum(F.when(F.col("event_type") == "PIPELINE_RUN_FAILED", 1).otherwise(0))
            .cast("long")
            .alias("failure_count"),
            F.sum(F.when(F.col("event_type") == "QUALITY_CHECK_FAILED", 1).otherwise(0))
            .cast("long")
            .alias("quality_failure_count"),
            F.sum(F.when(F.col("event_type") == "ANOMALY_DETECTED", 1).otherwise(0))
            .cast("long")
            .alias("anomaly_count"),
            F.sum(F.when(F.col("event_type") == "RECOVERY_EXECUTION_COMPLETED", 1).otherwise(0))
            .cast("long")
            .alias("recovery_success_count"),
            F.sum(F.when(F.col("event_type") == "RECOVERY_EXECUTION_FAILED", 1).otherwise(0))
            .cast("long")
            .alias("recovery_failure_count"),
            F.lit(0).cast("long").alias("late_event_count"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            F.col("pipeline_name"),
            F.col("event_type"),
            F.col("event_count"),
            F.col("failure_count"),
            F.col("quality_failure_count"),
            F.col("anomaly_count"),
            F.col("recovery_success_count"),
            F.col("recovery_failure_count"),
            F.col("late_event_count"),
            F.current_timestamp().alias("processing_timestamp"),
        )
    )
    return agg_df


class SparkStreamingRepository:
    """Persists Spark Structured Streaming run, micro-batch, & 1m metrics in SQLite."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        initialize_database(self.db_path)

    def start_run(
        self,
        *,
        query_name: str,
        consumer_group_id: str,
        topics: list[str],
        starting_offsets: str,
        checkpoint_path: str,
    ) -> str:
        run_id = f"srun-{uuid.uuid4().hex[:12]}"
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO lakehouse_streaming_runs (
                    stream_run_id, query_name, consumer_group_id, topics_json,
                    starting_offsets, checkpoint_path, status, started_timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, 'RUNNING', ?)
                """,
                (
                    run_id,
                    query_name,
                    consumer_group_id,
                    json.dumps(topics),
                    starting_offsets,
                    checkpoint_path,
                    _utc_now(),
                ),
            )
        return run_id

    def finish_run(
        self,
        stream_run_id: str,
        *,
        status: str,
        accepted_events: int,
        rejected_events: int,
        duplicate_events: int,
        late_events: int,
        micro_batches_committed: int,
        metrics_rows_written: int,
        java_rss_mb: float,
        python_rss_mb: float,
        kafka_container_mb: float | None,
        error_message: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                UPDATE lakehouse_streaming_runs
                SET status = ?,
                    accepted_events = ?,
                    rejected_events = ?,
                    duplicate_events = ?,
                    late_events = ?,
                    micro_batches_committed = ?,
                    metrics_rows_written = ?,
                    java_rss_mb = ?,
                    python_rss_mb = ?,
                    kafka_container_mb = ?,
                    ended_timestamp = ?,
                    error_message = ?,
                    details_json = ?
                WHERE stream_run_id = ?
                """,
                (
                    status,
                    accepted_events,
                    rejected_events,
                    duplicate_events,
                    late_events,
                    micro_batches_committed,
                    metrics_rows_written,
                    round(float(java_rss_mb), 2),
                    round(float(python_rss_mb), 2),
                    round(float(kafka_container_mb), 2)
                    if kafka_container_mb is not None
                    else None,
                    _utc_now(),
                    error_message,
                    json.dumps(details or {}),
                    stream_run_id,
                ),
            )

    def record_microbatch(
        self,
        *,
        stream_run_id: str,
        query_name: str,
        batch_id: int,
        input_rows: int,
        accepted_rows: int,
        rejected_rows: int,
        duplicate_rows: int,
        late_rows: int,
        duration_seconds: float,
        operational_snapshot_id: str | None,
        rejected_snapshot_id: str | None,
        offset_ranges: dict[str, Any],
    ) -> str:
        rec_id = f"mb-{uuid.uuid4().hex[:12]}"
        safe_dur = max(float(duration_seconds), 0.001)
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO lakehouse_streaming_batches (
                    batch_record_id, stream_run_id, query_name, batch_id,
                    input_rows, accepted_rows, rejected_rows, duplicate_rows, late_rows,
                    duration_seconds, input_rows_per_sec, processed_rows_per_sec,
                    operational_snapshot_id, rejected_snapshot_id, kafka_offsets_json,
                    committed_timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    rec_id,
                    stream_run_id,
                    query_name,
                    int(batch_id),
                    int(input_rows),
                    int(accepted_rows),
                    int(rejected_rows),
                    int(duplicate_rows),
                    int(late_rows),
                    round(float(duration_seconds), 4),
                    round(input_rows / safe_dur, 2),
                    round((accepted_rows + rejected_rows) / safe_dur, 2),
                    operational_snapshot_id,
                    rejected_snapshot_id,
                    json.dumps(offset_ranges),
                    _utc_now(),
                ),
            )
        return rec_id

    def upsert_window_metrics(
        self,
        rows: list[dict[str, Any]],
        *,
        snapshot_id: str | None,
    ) -> int:
        if not rows:
            return 0
        now = _utc_now()
        with sqlite_connection(self.db_path) as conn:
            for r in rows:
                ws = str(r["window_start"])
                we = str(r["window_end"])
                pname = str(r["pipeline_name"])
                etype = str(r["event_type"])
                mkey = f"{ws}|{we}|{pname}|{etype}"
                conn.execute(
                    """
                    INSERT INTO lakehouse_streaming_metrics_1m (
                        metric_key, window_start, window_end, pipeline_name, event_type,
                        event_count, failure_count, quality_failure_count, anomaly_count,
                        recovery_success_count, recovery_failure_count, late_event_count,
                        iceberg_snapshot_id, updated_timestamp
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(metric_key) DO UPDATE SET
                        event_count = excluded.event_count,
                        failure_count = excluded.failure_count,
                        quality_failure_count = excluded.quality_failure_count,
                        anomaly_count = excluded.anomaly_count,
                        recovery_success_count = excluded.recovery_success_count,
                        recovery_failure_count = excluded.recovery_failure_count,
                        late_event_count = excluded.late_event_count,
                        iceberg_snapshot_id = COALESCE(
                            excluded.iceberg_snapshot_id,
                            lakehouse_streaming_metrics_1m.iceberg_snapshot_id
                        ),
                        updated_timestamp = excluded.updated_timestamp
                    """,
                    (
                        mkey,
                        ws,
                        we,
                        pname,
                        etype,
                        int(r["event_count"]),
                        int(r["failure_count"]),
                        int(r["quality_failure_count"]),
                        int(r["anomaly_count"]),
                        int(r["recovery_success_count"]),
                        int(r["recovery_failure_count"]),
                        int(r.get("late_event_count") or 0),
                        snapshot_id,
                        now,
                    ),
                )
        return len(rows)

    def list_runs(self, *, limit: int = 30) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM lakehouse_streaming_runs ORDER BY started_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        out = []
        for r in rows:
            item = dict(r)
            item["topics"] = json.loads(item.get("topics_json") or "[]")
            item["details"] = json.loads(item.get("details_json") or "{}")
            out.append(item)
        return out

    def list_batches(self, *, limit: int = 50) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM lakehouse_streaming_batches "
                "ORDER BY committed_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        out = []
        for r in rows:
            item = dict(r)
            item["kafka_offsets"] = json.loads(item.get("kafka_offsets_json") or "{}")
            out.append(item)
        return out

    def list_metrics_1m(self, *, limit: int = 100) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM lakehouse_streaming_metrics_1m "
                "ORDER BY window_start DESC, event_count DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]
