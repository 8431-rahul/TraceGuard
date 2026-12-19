"""High-level Phase 7B Kafka -> Spark Structured Streaming -> Apache Iceberg service."""

from __future__ import annotations

import json
import logging
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.metadata.database import sqlite_connection
from traceguard.spark_engine.config import STREAMING_ICEBERG_TABLES, resolve_spark_paths
from traceguard.spark_engine.iceberg_catalog import IcebergCatalogManager
from traceguard.spark_engine.kafka_source import (
    create_kafka_streaming_source,
    inspect_streaming_prerequisites,
    resolve_operational_topics,
    verify_kafka_connector_loaded,
)
from traceguard.spark_engine.metrics import SparkMetadataRepository
from traceguard.spark_engine.session import (
    SparkEnvironmentError,
    get_or_create_spark_session,
    stop_active_spark_session,
)
from traceguard.spark_engine.snapshots import list_table_snapshots
from traceguard.spark_engine.streaming_metrics import (
    SparkStreamingRepository,
    build_event_time_metrics_stream,
)
from traceguard.spark_engine.streaming_parser import parse_kafka_microbatch_records
from traceguard.spark_engine.streaming_reliability import (
    SparkStreamingLineageRecorder,
    inspect_checkpoint_directories,
    measure_streaming_memory_mb,
)
from traceguard.spark_engine.streaming_writer import StreamingIcebergWriter
from traceguard.streaming.models import EventType, TraceGuardEvent
from traceguard.streaming.producer import TraceGuardKafkaProducer
from traceguard.streaming.schema_registry import resolve_topic_and_key
from traceguard.streaming.topics import TopicAdminService, is_broker_reachable

logger = logging.getLogger("traceguard.spark_engine.streaming")


class SparkStreamingService:
    """Orchestrates Spark Structured Streaming from Kafka KRaft to Iceberg."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.repo = SparkStreamingRepository(config.storage.metadata_db)
        self.lakehouse_repo = SparkMetadataRepository(config.storage.metadata_db)
        self.lineage = SparkStreamingLineageRecorder(config)

    # ------------------------------------------------------------------
    # STATUS & VALIDATION
    # ------------------------------------------------------------------
    def status(self) -> dict[str, Any]:
        """Return prerequisite, broker, checkpoint, & SQLite stats without starting Spark."""
        prereqs = inspect_streaming_prerequisites(self.config)
        checkpoints = inspect_checkpoint_directories(self.config)
        runs = self.repo.list_runs(limit=20)
        batches = self.repo.list_batches(limit=30)
        metrics_1m = self.repo.list_metrics_1m(limit=50)
        rejected = self.list_rejected_sqlite(limit=50)
        snaps = self.lakehouse_repo.list_recorded_snapshots(limit=50)
        stream_snaps = [s for s in snaps if ".streaming." in str(s.get("table_name", ""))]
        return {
            **prereqs,
            "checkpoints": checkpoints,
            "runs": runs,
            "batches": batches,
            "metrics_1m": metrics_1m,
            "rejected_recent": rejected,
            "streaming_snapshots": stream_snaps,
            "latest_run": runs[0] if runs else None,
        }

    def validate(self, *, stop_after: bool = True) -> dict[str, Any]:
        """Validate SparkSession, Kafka connector classes, Iceberg tables, & broker."""
        prereqs = inspect_streaming_prerequisites(self.config)
        if not prereqs["streaming_jars_ready"]:
            return {
                "valid": False,
                "prereqs": prereqs,
                "error": "Kafka connector or Spark/Iceberg prerequisite JARs missing.",
            }
        try:
            spark, _, fs_info = get_or_create_spark_session(self.config)
            k_conn = verify_kafka_connector_loaded(spark)
            tables = IcebergCatalogManager(spark, self.config).ensure_streaming_tables()
            return {
                "valid": bool(fs_info["selected_bare_local_fs"] and k_conn["connector_loaded"]),
                "spark_version": spark.version,
                "hadoop_version": fs_info["hadoop_version"],
                "connector_loaded": k_conn["connector_loaded"],
                "connector_classes": k_conn["classes"],
                "streaming_tables": tables,
                "broker_online": prereqs["broker_online"],
                "bootstrap_servers": prereqs["bootstrap_servers"],
                "consumer_group_id": prereqs["consumer_group_id"],
            }
        finally:
            if stop_after:
                stop_active_spark_session()

    # ------------------------------------------------------------------
    # MICRO-BATCH PROCESSOR & STREAMING RUNNER
    # ------------------------------------------------------------------
    def _record_rejected_sqlite(
        self,
        rejected_rows: list[dict[str, Any]],
        *,
        stream_run_id: str,
    ) -> None:
        if not rejected_rows:
            return
        with sqlite_connection(self.config.storage.metadata_db) as conn:
            for r in rejected_rows:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO lakehouse_streaming_rejected (
                        rejection_id, stream_run_id, kafka_topic, kafka_partition,
                        kafka_offset, event_id, event_version, validation_failure_reason,
                        redacted_message_excerpt, rejection_timestamp, stream_batch_id
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        r["rejection_id"],
                        stream_run_id,
                        r["kafka_topic"],
                        int(r["kafka_partition"]),
                        int(r["kafka_offset"]),
                        r.get("event_id"),
                        r.get("event_version"),
                        r["validation_failure_reason"],
                        r["redacted_message_excerpt"],
                        r["rejection_timestamp"].isoformat(),
                        int(r["stream_batch_id"]),
                    ),
                )

    def list_rejected_sqlite(self, *, limit: int = 50) -> list[dict[str, Any]]:
        with sqlite_connection(self.config.storage.metadata_db) as conn:
            rows = conn.execute(
                "SELECT * FROM lakehouse_streaming_rejected "
                "ORDER BY rejection_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]

    def process_raw_microbatch(
        self,
        spark: Any,
        raw_rows: list[Any],
        *,
        batch_id: int,
        stream_run_id: str,
        topics: list[str],
        consumer_group_id: str,
        query_name: str,
        checkpoint_path: str,
        state: dict[str, Any],
    ) -> dict[str, Any]:
        """Parse, deduplicate, & idempotently persist one bounded raw Kafka micro-batch."""
        t0 = time.perf_counter()
        wm_mins = self.config.spark_config.streaming.watermark_delay_minutes
        accepted_rows, rejected_rows, parse_stats, next_max_ts = parse_kafka_microbatch_records(
            raw_rows,
            batch_id=batch_id,
            watermark_delay_minutes=wm_mins,
            prior_max_event_ts=state.get("max_event_ts"),
        )
        state["max_event_ts"] = next_max_ts

        writer = StreamingIcebergWriter(spark, self.config)
        op_res = writer.merge_operational_events(accepted_rows, batch_id=batch_id)
        rej_res = writer.merge_rejected_events(rejected_rows, batch_id=batch_id)
        self._record_rejected_sqlite(rejected_rows, stream_run_id=stream_run_id)

        dur_s = round(time.perf_counter() - t0, 4)
        total_dups = parse_stats["intra_batch_duplicates"] + op_res["cross_batch_duplicates"]

        self.repo.record_microbatch(
            stream_run_id=stream_run_id,
            query_name=query_name,
            batch_id=batch_id,
            input_rows=parse_stats["input_rows"],
            accepted_rows=op_res["inserted"],
            rejected_rows=rej_res["inserted"],
            duplicate_rows=total_dups,
            late_rows=parse_stats["late_rows"],
            duration_seconds=dur_s,
            operational_snapshot_id=op_res["snapshot_id"],
            rejected_snapshot_id=rej_res["snapshot_id"],
            offset_ranges=parse_stats["offset_ranges"],
        )

        # Sync live Iceberg streaming snapshot observations & lineage metadata
        exec_prov = self.config.anomaly_config.provenance.execution_observation_provenance.value
        biz_prov = self.config.anomaly_config.provenance.business_data_provenance.value
        for tbl in (writer.operational_table, writer.rejected_table):
            snaps = list_table_snapshots(spark, tbl, limit=5)
            if snaps:
                self.lakehouse_repo.record_snapshot_observations(
                    table_name=tbl,
                    snapshots=snaps,
                    execution_provenance=exec_prov,
                    business_data_provenance=biz_prov,
                )

        if op_res["inserted"] > 0 or rej_res["inserted"] > 0:
            self.lineage.record_streaming_batch_lineage(
                topics=topics,
                consumer_group=consumer_group_id,
                query_name=query_name,
                stream_run_id=stream_run_id,
                checkpoint_path=checkpoint_path,
                batch_id=batch_id,
                operational_table_fqn=writer.operational_table,
                operational_snapshot_id=op_res["snapshot_id"],
                accepted_count=op_res["inserted"],
                rejected_table_fqn=writer.rejected_table,
                rejected_snapshot_id=rej_res["snapshot_id"],
                rejected_count=rej_res["inserted"],
                offset_ranges=parse_stats["offset_ranges"],
            )

        state["accepted_events"] += op_res["inserted"]
        state["rejected_events"] += rej_res["inserted"]
        state["duplicate_events"] += total_dups
        state["late_events"] += parse_stats["late_rows"]
        state["micro_batches"] += 1

        return {
            "batch_id": batch_id,
            "input_rows": parse_stats["input_rows"],
            "accepted_inserted": op_res["inserted"],
            "rejected_inserted": rej_res["inserted"],
            "duplicates": total_dups,
            "late_events": parse_stats["late_rows"],
            "operational_snapshot_id": op_res["snapshot_id"],
            "rejected_snapshot_id": rej_res["snapshot_id"],
            "duration_seconds": dur_s,
        }

    def run_streaming(
        self,
        *,
        topics: list[str] | None = None,
        starting_offsets: str | None = None,
        max_offsets_per_trigger: int | None = None,
        trigger_interval_seconds: int | None = None,
        duration_seconds: float = 30.0,
        checkpoint_base_override: Path | None = None,
        available_now: bool = False,
        enable_metrics_query: bool = True,
        fail_on_data_loss: bool | None = None,
        stop_after: bool = True,
    ) -> dict[str, Any]:
        """Run bounded or Ctrl+C-interruptible Kafka -> Spark Structured Streaming -> Iceberg."""
        if not is_broker_reachable(self.config):
            raise SparkEnvironmentError(
                f"Kafka broker at {self.config.spark_config.streaming.bootstrap_servers} is "
                "OFFLINE. Start optionally with `traceguard streaming broker start`."
            )

        st_cfg = self.config.spark_config.streaming
        chosen_topics = resolve_operational_topics(self.config, topics)
        paths = resolve_spark_paths(self.config)
        cp_base = (checkpoint_base_override or paths.checkpoint_base_dir).resolve()
        cp_events = cp_base / "events"
        cp_metrics = cp_base / "metrics_1m"
        cp_events.mkdir(parents=True, exist_ok=True)
        cp_metrics.mkdir(parents=True, exist_ok=True)

        offsets_mode = starting_offsets or st_cfg.starting_offsets
        trigger_sec = int(trigger_interval_seconds or st_cfg.trigger_interval_seconds)

        stream_run_id = self.repo.start_run(
            query_name=st_cfg.query_name_events,
            consumer_group_id=st_cfg.consumer_group_id,
            topics=chosen_topics,
            starting_offsets=offsets_mode,
            checkpoint_path=str(cp_events),
        )

        state: dict[str, Any] = {
            "accepted_events": 0,
            "rejected_events": 0,
            "duplicate_events": 0,
            "late_events": 0,
            "micro_batches": 0,
            "metrics_rows_written": 0,
            "max_event_ts": None,
        }
        q_events = None
        q_metrics = None
        final_status = "COMPLETED"
        err_msg: str | None = None
        mem_stats: dict[str, Any] = {
            "java_rss_mb": 0.0,
            "python_rss_mb": 0.0,
            "kafka_container_mb": None,
        }

        try:
            spark, _, _ = get_or_create_spark_session(self.config)
            k_conn = verify_kafka_connector_loaded(spark)
            if not k_conn["connector_loaded"]:
                raise SparkEnvironmentError(f"Kafka connector classes missing: {k_conn['classes']}")
            IcebergCatalogManager(spark, self.config).ensure_streaming_tables()

            raw_stream_df, source_meta = create_kafka_streaming_source(
                spark,
                self.config,
                topics=chosen_topics,
                starting_offsets=offsets_mode,
                max_offsets_per_trigger=max_offsets_per_trigger,
                fail_on_data_loss=fail_on_data_loss,
            )

            def _handle_events_batch(batch_df: Any, batch_id: int) -> None:
                rows = batch_df.select(
                    "topic", "partition", "offset", "timestamp", "value"
                ).collect()
                if not rows:
                    return
                self.process_raw_microbatch(
                    spark,
                    rows,
                    batch_id=batch_id,
                    stream_run_id=stream_run_id,
                    topics=chosen_topics,
                    consumer_group_id=st_cfg.consumer_group_id,
                    query_name=st_cfg.query_name_events,
                    checkpoint_path=str(cp_events),
                    state=state,
                )

            writer_ev = (
                raw_stream_df.writeStream.queryName(st_cfg.query_name_events)
                .option("checkpointLocation", str(cp_events))
                .foreachBatch(_handle_events_batch)
            )
            if available_now:
                writer_ev = writer_ev.trigger(availableNow=True)
            else:
                writer_ev = writer_ev.trigger(processingTime=f"{trigger_sec} seconds")
            q_events = writer_ev.start()

            if enable_metrics_query:
                metrics_stream_df, _ = create_kafka_streaming_source(
                    spark,
                    self.config,
                    topics=chosen_topics,
                    starting_offsets=offsets_mode,
                    max_offsets_per_trigger=max_offsets_per_trigger,
                    fail_on_data_loss=fail_on_data_loss,
                )
                agg_stream = build_event_time_metrics_stream(metrics_stream_df, self.config)
                ice_writer = StreamingIcebergWriter(spark, self.config)

                def _handle_metrics_batch(metrics_df: Any, batch_id: int) -> None:
                    res = ice_writer.merge_window_metrics_df(metrics_df, batch_id=batch_id)
                    if res["rows_written"] > 0:
                        self.repo.upsert_window_metrics(
                            res["rows"], snapshot_id=res["snapshot_id"]
                        )
                        snaps = list_table_snapshots(spark, ice_writer.metrics_table, limit=5)
                        if snaps:
                            self.lakehouse_repo.record_snapshot_observations(
                                table_name=ice_writer.metrics_table,
                                snapshots=snaps,
                                execution_provenance=(
                                    self.config.anomaly_config.provenance.execution_observation_provenance.value
                                ),
                                business_data_provenance=(
                                    self.config.anomaly_config.provenance.business_data_provenance.value
                                ),
                            )
                        state["metrics_rows_written"] += res["rows_written"]

                writer_m = (
                    agg_stream.writeStream.queryName(st_cfg.query_name_metrics)
                    .outputMode("append")
                    .option("checkpointLocation", str(cp_metrics))
                    .foreachBatch(_handle_metrics_batch)
                )
                if available_now:
                    writer_m = writer_m.trigger(availableNow=True)
                else:
                    writer_m = writer_m.trigger(processingTime=f"{trigger_sec} seconds")
                q_metrics = writer_m.start()

            if available_now:
                q_events.awaitTermination(max(int(duration_seconds), 30))
                if q_metrics is not None:
                    q_metrics.awaitTermination(max(int(duration_seconds), 30))
            else:
                deadline = time.monotonic() + float(duration_seconds)
                while time.monotonic() < deadline:
                    if not q_events.isActive:
                        break
                    time.sleep(0.5)

            mem_stats = measure_streaming_memory_mb(spark, self.config)
            return {
                "stream_run_id": stream_run_id,
                "status": final_status,
                "source": source_meta,
                "checkpoint_events": str(cp_events),
                "checkpoint_metrics": str(cp_metrics),
                "accepted_events": state["accepted_events"],
                "rejected_events": state["rejected_events"],
                "duplicate_events": state["duplicate_events"],
                "late_events": state["late_events"],
                "micro_batches_committed": state["micro_batches"],
                "metrics_rows_written": state["metrics_rows_written"],
                "memory": mem_stats,
            }
        except KeyboardInterrupt:
            final_status = "STOPPED_SIGINT"
            return {
                "stream_run_id": stream_run_id,
                "status": final_status,
                "accepted_events": state["accepted_events"],
                "rejected_events": state["rejected_events"],
                "duplicate_events": state["duplicate_events"],
                "micro_batches_committed": state["micro_batches"],
            }
        except Exception as exc:
            final_status = "FAILED"
            err_msg = str(exc)
            raise
        finally:
            for q in (q_events, q_metrics):
                if q is not None and q.isActive:
                    try:
                        q.stop()
                        q.awaitTermination(15)
                    except Exception:
                        pass
            self.repo.finish_run(
                stream_run_id,
                status=final_status,
                accepted_events=state["accepted_events"],
                rejected_events=state["rejected_events"],
                duplicate_events=state["duplicate_events"],
                late_events=state["late_events"],
                micro_batches_committed=state["micro_batches"],
                metrics_rows_written=state["metrics_rows_written"],
                java_rss_mb=mem_stats["java_rss_mb"],
                python_rss_mb=mem_stats["python_rss_mb"],
                kafka_container_mb=mem_stats.get("kafka_container_mb"),
                error_message=err_msg,
            )
            if stop_after:
                stop_active_spark_session()

    # ------------------------------------------------------------------
    # CATALOG, REJECTED, SNAPSHOTS & BOUNDED LIVE INTEGRATION TEST
    # ------------------------------------------------------------------
    def list_streaming_tables(self, *, stop_after: bool = True) -> list[dict[str, Any]]:
        try:
            spark, _, _ = get_or_create_spark_session(self.config)
            mgr = IcebergCatalogManager(spark, self.config)
            mgr.ensure_streaming_tables()
            cat = self.config.spark_config.iceberg.catalog_name
            out = []
            for key in STREAMING_ICEBERG_TABLES:
                fqn = f"{cat}.{key}"
                out.append(mgr.inspect_table_metadata(fqn))
            return out
        finally:
            if stop_after:
                stop_active_spark_session()

    def list_streaming_snapshots(
        self,
        table: str = "streaming.operational_events",
        *,
        limit: int = 20,
        stop_after: bool = True,
    ) -> list[dict[str, Any]]:
        cat = self.config.spark_config.iceberg.catalog_name
        fqn = table if table.startswith(f"{cat}.") else f"{cat}.{table}"
        try:
            spark, _, _ = get_or_create_spark_session(self.config)
            IcebergCatalogManager(spark, self.config).ensure_streaming_tables()
            return list_table_snapshots(spark, fqn, limit=limit)
        finally:
            if stop_after:
                stop_active_spark_session()

    def run_live_integration_test(
        self,
        *,
        events: int = 100,
        checkpoint_dir: Path | None = None,
        stop_after: bool = True,
    ) -> dict[str, Any]:
        """Publish >=100 synthetic operational + malformed events, stream, restart & verify."""
        if not is_broker_reachable(self.config):
            raise SparkEnvironmentError(
                f"Kafka broker offline at {self.config.spark_config.streaming.bootstrap_servers}. "
                "Start optionally with `traceguard streaming broker start`."
            )

        TopicAdminService(self.config).init_topics()
        producer = TraceGuardKafkaProducer(self.config)
        paths = resolve_spark_paths(self.config)
        # Use dedicated persistent checkpoint path unless isolated override requested
        cp_root = (checkpoint_dir or paths.checkpoint_base_dir).resolve()
        st_cfg = self.config.spark_config.streaming
        chosen_topics = resolve_operational_topics(self.config)

        # Snapshot current Kafka topic/partition high-watermarks right before fresh publishing
        from confluent_kafka import Consumer, TopicPartition

        probe_consumer = Consumer(
            {
                "bootstrap.servers": st_cfg.bootstrap_servers,
                "group.id": f"traceguard-hwm-probe-{uuid.uuid4().hex[:6]}",
            }
        )
        pre_publish_offsets: dict[str, dict[str, int]] = {}
        try:
            md = probe_consumer.list_topics(timeout=5.0)
            for t_name in chosen_topics:
                t_meta = md.topics.get(t_name)
                if t_meta is None:
                    continue
                part_offsets: dict[str, int] = {}
                for pid in sorted(t_meta.partitions):
                    _, hi = probe_consumer.get_watermark_offsets(
                        TopicPartition(t_name, pid), timeout=3.0
                    )
                    part_offsets[str(pid)] = max(int(hi), 0)
                pre_publish_offsets[t_name] = part_offsets
        finally:
            probe_consumer.close()

        total_valid = max(int(events), 10)
        base_time = datetime.now(UTC) - timedelta(minutes=25)
        event_cycle = list(EventType)
        pipelines = ["customers_ingestion", "orders_ingestion", "daily_revenue_mart"]
        published_batch1_ids: list[str] = []
        published_batch2_ids: list[str] = []
        published_late_ids: list[str] = []
        published_flush_ids: list[str] = []

        # Batch 1: valid events spanning 20m (-25m to -5m) + 2 malformed events
        for i in range(total_valid):
            etype = event_cycle[i % len(event_cycle)]
            pname = pipelines[i % len(pipelines)]
            ev_ts = (base_time + timedelta(seconds=i * 12)).isoformat()
            payload_by_type = {
                EventType.PIPELINE_RUN_STARTED: {"pipeline_name": pname},
                EventType.PIPELINE_RUN_COMPLETED: {
                    "execution_status": "SUCCESS",
                    "records_read": 500,
                    "records_written": 500,
                },
                EventType.PIPELINE_RUN_FAILED: {"error_message": "Simulated test fault"},
                EventType.QUALITY_CHECK_COMPLETED: {
                    "dataset_name": "orders",
                    "overall_status": "PASS",
                },
                EventType.QUALITY_CHECK_FAILED: {
                    "dataset_name": "orders",
                    "failed_checks": ["null_percentage"],
                },
                EventType.ANOMALY_DETECTED: {
                    "anomaly_id": f"anom-live-{i}",
                    "detector_name": "isolation_forest",
                    "severity": "MEDIUM",
                },
                EventType.INCIDENT_CREATED: {
                    "incident_id": f"inc-live-7b-{i % 3}",
                    "incident_type": "QUALITY_GATE",
                    "severity": "HIGH",
                },
                EventType.DATASET_VERSION_CREATED: {
                    "dataset_id": "silver.orders",
                    "dataset_version_id": f"ver-live-{i}",
                    "version_status": "VALID",
                },
                EventType.RECOVERY_PLAN_APPROVED: {
                    "plan_id": f"plan-live-{i}",
                    "plan_hash": "abc123",
                    "recovery_action": "RETRY_PIPELINE",
                },
                EventType.RECOVERY_EXECUTION_STARTED: {
                    "execution_id": f"exec-live-{i}",
                    "plan_id": f"plan-live-{i}",
                    "action_type": "RETRY_PIPELINE",
                },
                EventType.RECOVERY_EXECUTION_COMPLETED: {
                    "execution_id": f"exec-live-{i}",
                    "plan_id": f"plan-live-{i}",
                    "reconciliation_status": "VALIDATED",
                },
                EventType.RECOVERY_EXECUTION_FAILED: {
                    "execution_id": f"exec-live-{i}",
                    "plan_id": f"plan-live-{i}",
                },
            }
            ev = TraceGuardEvent(
                event_type=etype,
                event_timestamp=ev_ts,
                event_source="traceguard.phase7b.live_test",
                traceguard_run_id=f"run-live7b-{i // 5}",
                pipeline_name=pname,
                incident_id=f"inc-live-7b-{i % 3}",
                dataset_id="silver.orders",
                correlation_id=f"corr-live7b-{i}",
                payload=payload_by_type[etype],
            )
            topic, pkey = resolve_topic_and_key(ev, self.config)
            pm = producer.publish_event(ev, topic=topic, partition_key=pkey)
            if pm.published != 1:
                raise SparkEnvironmentError(f"Failed publishing live event {ev.event_id}: {pm}")
            published_batch1_ids.append(ev.event_id)

        # Publish 2 malformed events (bad JSON + unsupported version with PII excerpt)
        bad_topic = self.config.streaming_config.topics.pipeline_events.name
        ok1, _, err1 = producer.publish_raw(
            topic=bad_topic,
            key="malformed",
            value_json="{invalid-json-test",
            validate_json_schema=False,
        )
        ok2, _, err2 = producer.publish_raw(
            topic=bad_topic,
            key="badver",
            value_json=(
                '{"event_id":"' + str(uuid.uuid4()) + '","event_version":"9.9",'
                '"event_type":"PIPELINE_RUN_STARTED","payload":{"email":"test@example.com"}}'
            ),
            validate_json_schema=False,
        )
        if not (ok1 and ok2):
            raise SparkEnvironmentError(f"Failed publishing malformed events: {err1}, {err2}")
        time.sleep(0.5)

        spark, _, _ = get_or_create_spark_session(self.config)
        IcebergCatalogManager(spark, self.config).ensure_streaming_tables()
        cat = self.config.spark_config.iceberg.catalog_name
        op_tbl = f"{cat}.{st_cfg.operational_events_table}"
        rej_tbl = f"{cat}.{st_cfg.rejected_events_table}"
        metrics_tbl = f"{cat}.{st_cfg.pipeline_metrics_1m_table}"

        # Run 1: Consume from pre-publish high-watermarks onto persistent checkpoint
        run1_offsets = json.dumps(pre_publish_offsets) if pre_publish_offsets else "earliest"
        run1 = self.run_streaming(
            starting_offsets=run1_offsets,
            checkpoint_base_override=cp_root,
            available_now=True,
            duration_seconds=90,
            stop_after=False,
        )
        cnt_after_1 = spark.sql(
            f"SELECT COUNT(*) AS total, COUNT(DISTINCT event_id) AS uniq FROM {op_tbl}"
        ).collect()[0]

        # Batch 2: 10 fresh resume events (+15m) + 2 explicit late-arriving events (-30m)
        for j in range(10):
            ev2 = TraceGuardEvent(
                event_type=EventType.PIPELINE_RUN_COMPLETED,
                event_timestamp=(datetime.now(UTC) + timedelta(minutes=15)).isoformat(),
                event_source="traceguard.phase7b.live_test",
                traceguard_run_id=f"run-live7b-resume-{j}",
                pipeline_name="orders_ingestion",
                correlation_id=f"corr-resume-{j}",
                payload={
                    "execution_status": "SUCCESS",
                    "records_read": 100,
                    "records_written": 100,
                },
            )
            t2, k2 = resolve_topic_and_key(ev2, self.config)
            producer.publish_event(ev2, topic=t2, partition_key=k2)
            published_batch2_ids.append(ev2.event_id)

        for k in range(2):
            ev_late = TraceGuardEvent(
                event_type=EventType.ANOMALY_DETECTED,
                event_timestamp=(datetime.now(UTC) - timedelta(minutes=30)).isoformat(),
                event_source="traceguard.phase7b.live_test",
                traceguard_run_id=f"run-live7b-late-{k}",
                pipeline_name="customers_ingestion",
                correlation_id=f"corr-late-{k}",
                payload={
                    "anomaly_id": f"anom-late-{k}",
                    "detector_name": "isolation_forest",
                    "severity": "HIGH",
                },
            )
            tl, kl = resolve_topic_and_key(ev_late, self.config)
            producer.publish_event(ev_late, topic=tl, partition_key=kl)
            published_late_ids.append(ev_late.event_id)

        time.sleep(0.5)
        run2 = self.run_streaming(
            starting_offsets="latest",
            checkpoint_base_override=cp_root,
            available_now=True,
            duration_seconds=90,
            stop_after=False,
        )

        # Batch 3: 1 watermark-advancing event (+16m) so Spark append evicts finalized 1m windows
        ev_flush = TraceGuardEvent(
            event_type=EventType.PIPELINE_RUN_COMPLETED,
            event_timestamp=(datetime.now(UTC) + timedelta(minutes=16)).isoformat(),
            event_source="traceguard.phase7b.live_test",
            traceguard_run_id="run-live7b-flush-0",
            pipeline_name="daily_revenue_mart",
            correlation_id="corr-flush-0",
            payload={
                "execution_status": "SUCCESS",
                "records_read": 30,
                "records_written": 30,
            },
        )
        tf, kf = resolve_topic_and_key(ev_flush, self.config)
        producer.publish_event(ev_flush, topic=tf, partition_key=kf)
        published_flush_ids.append(ev_flush.event_id)

        time.sleep(0.5)
        run3_flush = self.run_streaming(
            starting_offsets="latest",
            checkpoint_base_override=cp_root,
            available_now=True,
            duration_seconds=90,
            stop_after=False,
        )

        # Run 4: Empty restart on same persistent checkpoint -> verify 0 new & 0 duplicate rows
        run4_empty_restart = self.run_streaming(
            starting_offsets="latest",
            checkpoint_base_override=cp_root,
            available_now=True,
            duration_seconds=60,
            stop_after=False,
        )

        cnt_after_all = spark.sql(
            f"SELECT COUNT(*) AS total, COUNT(DISTINCT event_id) AS uniq, "
            f"SUM(CASE WHEN is_late_event THEN 1 ELSE 0 END) AS late_cnt "
            f"FROM {op_tbl}"
        ).collect()[0]
        rej_cnt_all = int(spark.sql(f"SELECT COUNT(*) AS c FROM {rej_tbl}").collect()[0]["c"])
        m_cnt_all = int(spark.sql(f"SELECT COUNT(*) AS c FROM {metrics_tbl}").collect()[0]["c"])
        op_snaps = list_table_snapshots(spark, op_tbl, limit=10)
        rej_snaps = list_table_snapshots(spark, rej_tbl, limit=10)
        m_snaps = list_table_snapshots(spark, metrics_tbl, limit=10)
        sample_coords = [
            r.asDict(recursive=True)
            for r in spark.sql(
                f"SELECT event_id, event_type, kafka_topic, kafka_partition, kafka_offset, "
                f"is_late_event, stream_batch_id FROM {op_tbl} "
                f"ORDER BY ingestion_timestamp DESC LIMIT 5"
            ).collect()
        ]
        all_published_ids = (
            published_batch1_ids + published_batch2_ids + published_late_ids + published_flush_ids
        )
        all_unique_generated = len(set(all_published_ids))
        missing_check = spark.sql(f"SELECT event_id FROM {op_tbl}").collect()
        persisted_ids = {str(r["event_id"]) for r in missing_check}
        missing_published = sorted(set(all_published_ids) - persisted_ids)

        if stop_after:
            stop_active_spark_session()

        return {
            "checkpoint_path": str(cp_root),
            "pre_publish_offsets": pre_publish_offsets,
            "published_valid_batch1": len(published_batch1_ids),
            "published_malformed": 2,
            "published_valid_batch2_resume": len(published_batch2_ids),
            "published_late_arrivals": len(published_late_ids),
            "published_flush_batch3": len(published_flush_ids),
            "published_valid_total": all_unique_generated,
            "missing_published_event_ids": missing_published,
            "run1": run1,
            "run2_restart_recovery": run2,
            "run3_watermark_flush": run3_flush,
            "run4_empty_restart": run4_empty_restart,
            "iceberg_total_after_run1": int(cnt_after_1["total"]),
            "iceberg_unique_after_run1": int(cnt_after_1["uniq"]),
            "iceberg_total_final": int(cnt_after_all["total"]),
            "iceberg_unique_final": int(cnt_after_all["uniq"]),
            "iceberg_late_events_flagged": int(cnt_after_all["late_cnt"] or 0),
            "iceberg_rejected_total": rej_cnt_all,
            "iceberg_metrics_1m_rows": m_cnt_all,
            "iceberg_snapshots_counts": {
                "operational_events": len(op_snaps),
                "rejected_events": len(rej_snaps),
                "pipeline_metrics_1m": len(m_snaps),
            },
            "sample_kafka_coordinates": sample_coords,
            "zero_duplicates_verified": int(cnt_after_all["total"]) == int(cnt_after_all["uniq"]),
        }
