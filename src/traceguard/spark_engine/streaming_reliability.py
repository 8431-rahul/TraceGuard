"""Memory telemetry, checkpoint inspection, & Phase 3 lineage for Spark streaming."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.models import (
    EdgeOrigin,
    LineageDatasetRecord,
    LineageDatasetVersionRecord,
    LineageEdgeRecord,
    LineageInputRecord,
    LineageOutputRecord,
    LineagePipelineRunRecord,
    VersionStatus,
)
from traceguard.metadata.database import sqlite_connection
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.spark_engine.config import resolve_spark_paths
from traceguard.spark_engine.metrics import get_process_rss_mb
from traceguard.streaming.topics import is_broker_reachable


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _edge_id(src: str, tgt: str, rel: str) -> str:
    return f"edge-{hashlib.sha256(f'{src}|{tgt}|{rel}'.encode()).hexdigest()[:12]}"


def _parse_docker_mem_mb(raw_mem: str) -> float | None:
    """Parse '214.5MiB / 1GiB' from docker stats into MiB float."""
    first = raw_mem.split("/")[0].strip()
    try:
        if first.lower().endswith("gib"):
            return round(float(first[:-3].strip()) * 1024.0, 2)
        if first.lower().endswith("mib"):
            return round(float(first[:-3].strip()), 2)
        if first.lower().endswith("kib"):
            return round(float(first[:-3].strip()) / 1024.0, 2)
    except ValueError:
        return None
    return None


def measure_streaming_memory_mb(
    spark: SparkSession | None,
    config: TraceGuardConfig,
    *,
    include_docker_kafka: bool = True,
) -> dict[str, Any]:
    """Measure Python driver RSS, Spark Java JVM heap+non-heap/RSS, & optional Kafka mem."""
    python_rss_mb = get_process_rss_mb()
    java_heap_used_mb = 0.0
    java_heap_committed_mb = 0.0
    java_nonheap_committed_mb = 0.0
    java_os_rss_mb = 0.0

    if spark is not None:
        try:
            jvm = spark.sparkContext._jvm
            mf = jvm.java.lang.management.ManagementFactory
            mem_bean = mf.getMemoryMXBean()
            heap = mem_bean.getHeapMemoryUsage()
            nonheap = mem_bean.getNonHeapMemoryUsage()
            java_heap_used_mb = round(heap.getUsed() / (1024 * 1024), 2)
            java_heap_committed_mb = round(heap.getCommitted() / (1024 * 1024), 2)
            java_nonheap_committed_mb = round(nonheap.getCommitted() / (1024 * 1024), 2)
            java_os_rss_mb = round(java_heap_committed_mb + java_nonheap_committed_mb, 2)

            # Query exact Windows JVM process working set via PID if exposed by Java ProcessHandle
            if os.name == "nt":
                try:
                    pid = jvm.java.lang.ProcessHandle.current().pid()
                    out = subprocess.check_output(
                        ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                        text=True,
                        timeout=4,
                    ).strip()
                    if out and "," in out:
                        parts = [p.strip('"') for p in out.split('","')]
                        mem_field = parts[-1].replace(" K", "").replace(",", "").strip()
                        if mem_field.isdigit():
                            java_os_rss_mb = round(int(mem_field) / 1024.0, 2)
                except Exception:
                    pass
        except Exception:
            pass

    kafka_container_mb: float | None = None
    if include_docker_kafka and is_broker_reachable(config):
        try:
            res = subprocess.run(
                [
                    "docker",
                    "stats",
                    "--no-stream",
                    "--format",
                    "{{.MemUsage}}",
                    "traceguard-kafka-kafka-1",
                ],
                capture_output=True,
                text=True,
                timeout=5,
            )
            if res.returncode == 0 and res.stdout.strip():
                kafka_container_mb = _parse_docker_mem_mb(res.stdout.strip())
        except Exception:
            kafka_container_mb = None

    total_est = round(
        python_rss_mb + java_os_rss_mb + (kafka_container_mb or 0.0),
        2,
    )
    return {
        "python_rss_mb": python_rss_mb,
        "java_rss_mb": java_os_rss_mb,
        "java_heap_used_mb": java_heap_used_mb,
        "java_heap_committed_mb": java_heap_committed_mb,
        "java_nonheap_committed_mb": java_nonheap_committed_mb,
        "kafka_container_mb": kafka_container_mb,
        "total_estimated_footprint_mb": total_est,
    }


def _inspect_single_checkpoint(cp_dir: Path) -> dict[str, Any]:
    """Read latest batch ID & offset commit status cleanly from Spark checkpoint directory."""
    if not cp_dir.exists():
        return {
            "path": str(cp_dir),
            "exists": False,
            "last_offset_batch_id": None,
            "last_committed_batch_id": None,
            "latest_offsets": {},
        }
    offsets_dir = cp_dir / "offsets"
    commits_dir = cp_dir / "commits"

    def _numeric_files(d: Path) -> list[int]:
        if not d.is_dir():
            return []
        nums = []
        for f in d.iterdir():
            if f.is_file() and f.name.isdigit():
                nums.append(int(f.name))
        return sorted(nums)

    off_ids = _numeric_files(offsets_dir)
    com_ids = _numeric_files(commits_dir)
    latest_offsets: dict[str, Any] = {}
    if off_ids:
        latest_file = offsets_dir / str(off_ids[-1])
        try:
            lines = [
                ln.strip()
                for ln in latest_file.read_text(encoding="utf-8").splitlines()
                if ln.strip()
            ]
            # Spark Kafka offset log stores JSON on the last line after v1 + metadata header
            for ln in reversed(lines):
                if ln.startswith("{"):
                    latest_offsets = json.loads(ln)
                    break
        except Exception:
            latest_offsets = {}

    return {
        "path": str(cp_dir),
        "exists": True,
        "last_offset_batch_id": off_ids[-1] if off_ids else None,
        "last_committed_batch_id": com_ids[-1] if com_ids else None,
        "checkpoint_consistent": (off_ids[-1] == com_ids[-1]) if (off_ids and com_ids) else None,
        "latest_offsets": latest_offsets,
    }


def inspect_checkpoint_directories(config: TraceGuardConfig) -> dict[str, Any]:
    """Inspect persistent events & metrics checkpoint states without starting Spark."""
    paths = resolve_spark_paths(config)
    return {
        "base_dir": str(paths.checkpoint_base_dir),
        "events_query": _inspect_single_checkpoint(paths.checkpoint_base_dir / "events"),
        "metrics_query": _inspect_single_checkpoint(paths.checkpoint_base_dir / "metrics_1m"),
    }


class SparkStreamingLineageRecorder:
    """Extends Phase 3 lineage with Kafka topics -> Spark Streaming -> Iceberg snapshots."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.repo = LineageMetadataRepository(config.storage.metadata_db)

    def _register_dataset(
        self,
        *,
        dataset_id: str,
        dataset_name: str,
        canonical_path: str,
        storage_layer: str,
        file_format: str,
        columns: list[str],
        column_types: dict[str, str],
        row_count: int | None,
        business_output: bool = False,
    ) -> str:
        existing = self.repo.get_dataset(dataset_id)
        now = _utc_now()
        biz_prov = self.config.anomaly_config.provenance.business_data_provenance.value
        fp = hashlib.sha256(
            json.dumps(sorted(column_types.items())).encode()
        ).hexdigest()[:16]
        self.repo.upsert_dataset(
            LineageDatasetRecord(
                dataset_id=dataset_id,
                dataset_name=dataset_name,
                canonical_path=canonical_path,
                storage_layer=storage_layer,
                file_format=file_format,
                schema_fingerprint=fp,
                detected_columns=columns,
                column_types=column_types,
                row_count=row_count,
                business_output=business_output,
                business_data_provenance=biz_prov,
                is_declared=True,
                registration_timestamp=(
                    existing["registration_timestamp"] if existing is not None else now
                ),
                last_updated_timestamp=now,
            )
        )
        return fp

    def _upsert_edge(
        self,
        *,
        source_node_id: str,
        source_node_type: str,
        target_node_id: str,
        target_node_type: str,
        pipeline_name: str,
        relationship_type: str,
        now: str,
    ) -> None:
        self.repo.upsert_edge(
            LineageEdgeRecord(
                edge_id=_edge_id(source_node_id, target_node_id, relationship_type),
                source_node_id=source_node_id,
                source_node_type=source_node_type,
                target_node_id=target_node_id,
                target_node_type=target_node_type,
                pipeline_name=pipeline_name,
                relationship_type=relationship_type,
                origin=EdgeOrigin.OBSERVED,
                first_seen_at=now,
                last_seen_at=now,
            )
        )

    def record_streaming_batch_lineage(
        self,
        *,
        topics: list[str],
        consumer_group: str,
        query_name: str,
        stream_run_id: str,
        checkpoint_path: str,
        batch_id: int,
        operational_table_fqn: str,
        operational_snapshot_id: str | None,
        accepted_count: int,
        rejected_table_fqn: str,
        rejected_snapshot_id: str | None,
        rejected_count: int,
        offset_ranges: dict[str, Any],
    ) -> dict[str, Any]:
        """Record distinct Kafka topic -> Spark Streaming -> Iceberg snapshot lineage."""
        now = _utc_now()
        exec_prov = self.config.anomaly_config.provenance.execution_observation_provenance.value
        biz_prov = self.config.anomaly_config.provenance.business_data_provenance.value
        bootstrap = self.config.spark_config.streaming.bootstrap_servers
        cat = self.config.spark_config.iceberg.catalog_name
        run_key = f"{stream_run_id}-b{batch_id}"
        lineage_run_id = f"lrun-sstream-{uuid.uuid4().hex[:12]}"

        # Register pipeline FK cleanly in pipeline_definitions & pipeline_runs
        with sqlite_connection(self.config.storage.metadata_db) as conn:
            conn.execute(
                """
                INSERT INTO pipeline_definitions (
                    pipeline_name, dataset_name, description,
                    depends_on_json, config_json, updated_at
                )
                VALUES (?, ?, ?, '[]', '{}', ?)
                ON CONFLICT(pipeline_name) DO UPDATE SET updated_at = excluded.updated_at
                """,
                (
                    query_name,
                    operational_table_fqn,
                    f"Spark Structured Streaming query consuming Kafka -> {operational_table_fqn}",
                    now,
                ),
            )
            conn.execute(
                """
                INSERT OR IGNORE INTO pipeline_runs (
                    run_id, pipeline_name, execution_status, start_timestamp, end_timestamp,
                    execution_duration, records_read, records_written, number_of_invalid_records,
                    duplicate_percentage, null_percentage, execution_metadata
                )
                VALUES (?, ?, 'SUCCESS', ?, ?, 0.0, ?, ?, ?, 0.0, 0.0, ?)
                """,
                (
                    run_key,
                    query_name,
                    now,
                    now,
                    accepted_count + rejected_count,
                    accepted_count,
                    rejected_count,
                    json.dumps(
                        {
                            "engine": "spark_structured_streaming",
                            "consumer_group": consumer_group,
                            "checkpoint_path": checkpoint_path,
                            "micro_batch_id": batch_id,
                            "kafka_offsets": offset_ranges,
                        }
                    ),
                ),
            )

        self.repo.upsert_pipeline_run(
            LineagePipelineRunRecord(
                lineage_run_id=lineage_run_id,
                run_id=run_key,
                pipeline_name=query_name,
                execution_status="SUCCESS",
                execution_start=now,
                execution_end=now,
                execution_provenance=exec_prov,
                business_data_provenance=biz_prov,
                metadata={
                    "engine": "spark_structured_streaming",
                    "consumer_group": consumer_group,
                    "checkpoint_path": checkpoint_path,
                    "micro_batch_id": batch_id,
                    "kafka_offsets": offset_ranges,
                },
            )
        )

        pipe_node = f"pipeline:{query_name}"
        for topic in topics:
            t_ds_id = f"kafka.{topic}"
            t_uri = f"kafka://{bootstrap}/{topic}"
            self._register_dataset(
                dataset_id=t_ds_id,
                dataset_name=f"{topic} (kafka topic)",
                canonical_path=t_uri,
                storage_layer="EXTERNAL",
                file_format="json",
                columns=["event_id", "event_type", "event_timestamp", "payload"],
                column_types={
                    "event_id": "string",
                    "event_type": "string",
                    "event_timestamp": "string",
                    "payload": "json",
                },
                row_count=None,
            )
            self.repo.record_input(
                LineageInputRecord(
                    lineage_run_id=lineage_run_id,
                    run_id=run_key,
                    pipeline_name=query_name,
                    dataset_id=t_ds_id,
                    dataset_version_id=None,
                    input_path=t_uri,
                    record_count=None,
                    schema_fingerprint=None,
                    is_staged_override=False,
                )
            )
            self._upsert_edge(
                source_node_id=f"dataset:{t_ds_id}",
                source_node_type="DATASET",
                target_node_id=pipe_node,
                target_node_type="PIPELINE",
                pipeline_name=query_name,
                relationship_type="CONSUMES",
                now=now,
            )

        versions_recorded: list[str] = []
        outputs_to_record = [
            (
                operational_table_fqn,
                f"iceberg.{cat}.streaming.operational_events",
                f"iceberg://{cat}/streaming/operational_events",
                "SILVER",
                operational_snapshot_id,
                accepted_count,
                VersionStatus.VALID,
                "PRODUCES",
            ),
        ]
        if rejected_count > 0:
            outputs_to_record.append(
                (
                    rejected_table_fqn,
                    f"iceberg.{cat}.streaming.rejected_events",
                    f"iceberg://{cat}/streaming/rejected_events",
                    "QUARANTINE",
                    rejected_snapshot_id,
                    rejected_count,
                    VersionStatus.QUARANTINED,
                    "QUARANTINES",
                )
            )

        for tbl_fqn, ds_id, uri, layer, snap_id, cnt, v_stat, rel in outputs_to_record:
            self._register_dataset(
                dataset_id=ds_id,
                dataset_name=f"{tbl_fqn} (iceberg stream)",
                canonical_path=uri,
                storage_layer=layer,
                file_format="parquet",
                columns=["event_id", "kafka_topic", "kafka_offset"],
                column_types={
                    "event_id": "string",
                    "kafka_topic": "string",
                    "kafka_offset": "bigint",
                },
                row_count=cnt,
            )
            ver_id = f"ver-sstream-{uuid.uuid4().hex[:12]}"
            snap_fp = f"iceberg_snapshot:{snap_id}" if snap_id else "iceberg_snapshot:none"
            self.repo.record_dataset_version(
                LineageDatasetVersionRecord(
                    dataset_version_id=ver_id,
                    dataset_id=ds_id,
                    producing_pipeline=query_name,
                    producing_run_id=run_key,
                    lineage_run_id=lineage_run_id,
                    created_timestamp=now,
                    record_count=cnt,
                    schema_fingerprint=None,
                    content_fingerprint=snap_fp,
                    version_status=v_stat,
                    execution_provenance=exec_prov,
                    business_data_provenance=biz_prov,
                    file_path=uri,
                    notes=(
                        f"Micro-batch {batch_id} ({consumer_group}) committed to "
                        f"Iceberg snapshot {snap_id}; Kafka offsets={json.dumps(offset_ranges)}"
                    ),
                )
            )
            self.repo.record_output(
                LineageOutputRecord(
                    lineage_run_id=lineage_run_id,
                    run_id=run_key,
                    pipeline_name=query_name,
                    dataset_id=ds_id,
                    dataset_version_id=ver_id,
                    output_path=uri,
                    record_count=cnt,
                    schema_fingerprint=None,
                    version_status=v_stat,
                )
            )
            self._upsert_edge(
                source_node_id=pipe_node,
                source_node_type="PIPELINE",
                target_node_id=f"dataset:{ds_id}",
                target_node_type="DATASET",
                pipeline_name=query_name,
                relationship_type=rel,
                now=now,
            )
            versions_recorded.append(ver_id)

        return {
            "lineage_run_id": lineage_run_id,
            "run_key": run_key,
            "versions_recorded": versions_recorded,
        }
