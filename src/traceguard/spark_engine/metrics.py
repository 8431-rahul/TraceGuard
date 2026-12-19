"""SQLite lakehouse persistence & Windows process memory measurement helpers."""

from __future__ import annotations

import ctypes
import json
import os
import uuid
from ctypes import wintypes
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from traceguard.metadata.database import initialize_database, sqlite_connection


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def get_process_rss_mb() -> float:
    """Measure current Python/driver process working set RSS in MB safely on Windows."""
    if os.name == "nt":
        class _ProcessMemoryCounters(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        counters = _ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(counters)
        kernel32 = ctypes.windll.kernel32
        psapi = ctypes.windll.psapi
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        psapi.GetProcessMemoryInfo.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(_ProcessMemoryCounters),
            wintypes.DWORD,
        ]
        psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
        handle = kernel32.GetCurrentProcess()
        if psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb):
            return round(counters.PeakWorkingSetSize / (1024 * 1024), 2)
    return 0.0


class SparkMetadataRepository:
    """Stores Phase 7A Spark runs, Iceberg snapshot records, schema history, & benchmarks."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        initialize_database(self.db_path)

    def record_pipeline_run(
        self,
        *,
        pipeline_name: str,
        execution_status: str,
        spark_version: str,
        iceberg_version: str,
        master_mode: str,
        records_read: int,
        records_written: int,
        invalid_records: int,
        duration_seconds: float,
        target_table: str,
        snapshot_id: str | None,
        schema_fingerprint: str | None,
        reconciliation_status: str | None,
        execution_provenance: str,
        business_data_provenance: str,
        details: dict[str, Any] | None = None,
        started_timestamp: str | None = None,
    ) -> str:
        spark_run_id = f"spark-run-{uuid.uuid4().hex[:10]}"
        now_iso = utc_now_iso()
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO lakehouse_pipeline_runs (
                    spark_run_id, pipeline_name, execution_status, spark_version,
                    iceberg_version, master_mode, records_read, records_written,
                    invalid_records, duration_seconds, target_table, snapshot_id,
                    schema_fingerprint, reconciliation_status, execution_provenance,
                    business_data_provenance, details_json, started_timestamp, completed_timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    spark_run_id,
                    pipeline_name,
                    execution_status,
                    spark_version,
                    iceberg_version,
                    master_mode,
                    records_read,
                    records_written,
                    invalid_records,
                    round(duration_seconds, 4),
                    target_table,
                    snapshot_id,
                    schema_fingerprint,
                    reconciliation_status,
                    execution_provenance,
                    business_data_provenance,
                    json.dumps(details or {}),
                    started_timestamp or now_iso,
                    now_iso,
                ),
            )
        return spark_run_id

    def list_pipeline_runs(self, *, limit: int = 50) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM lakehouse_pipeline_runs ORDER BY completed_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        out = []
        for r in rows:
            item = dict(r)
            item["details"] = json.loads(item.get("details_json") or "{}")
            out.append(item)
        return out

    def record_snapshot_observations(
        self,
        *,
        table_name: str,
        snapshots: list[dict[str, Any]],
        execution_provenance: str,
        business_data_provenance: str,
        schema_fingerprint: str | None = None,
    ) -> None:
        now_iso = utc_now_iso()
        ns = table_name.split(".")[1] if table_name.count(".") >= 2 else ""
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                "UPDATE lakehouse_table_snapshots SET is_current = 0 WHERE table_name = ?",
                (table_name,),
            )
            for s in snapshots:
                snap_id = str(s["snapshot_id"])
                rec_id = f"{table_name}::{snap_id}"
                conn.execute(
                    """
                    INSERT INTO lakehouse_table_snapshots (
                        record_id, table_name, namespace_name, snapshot_id, parent_snapshot_id,
                        operation, committed_at, is_current, added_records, total_records,
                        added_files, total_files, total_size_bytes, schema_fingerprint,
                        execution_provenance, business_data_provenance, summary_json,
                        recorded_timestamp
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(record_id) DO UPDATE SET
                        is_current = excluded.is_current,
                        recorded_timestamp = excluded.recorded_timestamp,
                        summary_json = excluded.summary_json
                    """,
                    (
                        rec_id,
                        table_name,
                        ns,
                        snap_id,
                        s.get("parent_id"),
                        str(s.get("operation", "append")),
                        str(s.get("committed_at", now_iso)),
                        1 if s.get("is_current") else 0,
                        s.get("added_records"),
                        s.get("total_records"),
                        s.get("added_files"),
                        s.get("total_files"),
                        s.get("total_size_bytes"),
                        schema_fingerprint,
                        execution_provenance,
                        business_data_provenance,
                        json.dumps(s.get("summary") or {}),
                        now_iso,
                    ),
                )

    def list_recorded_snapshots(
        self, *, table_name: str | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM lakehouse_table_snapshots"
        params: list[Any] = []
        if table_name:
            sql += " WHERE table_name = ?"
            params.append(table_name)
        sql += " ORDER BY committed_at DESC LIMIT ?"
        params.append(limit)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        out = []
        for r in rows:
            item = dict(r)
            item["summary"] = json.loads(item.get("summary_json") or "{}")
            out.append(item)
        return out

    def record_schema_evolution(
        self,
        *,
        table_name: str,
        change_type: str,
        column_name: str,
        column_type: str,
        prior_schema: list[dict[str, Any]],
        new_schema: list[dict[str, Any]],
        snapshot_id_before: str | None,
        snapshot_id_after: str | None,
        notes: str | None = None,
    ) -> str:
        evo_id = f"evo-{uuid.uuid4().hex[:10]}"
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO lakehouse_schema_history (
                    evolution_id, table_name, change_type, column_name, column_type,
                    prior_schema_json, new_schema_json, snapshot_id_before,
                    snapshot_id_after, notes, created_timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    evo_id,
                    table_name,
                    change_type,
                    column_name,
                    column_type,
                    json.dumps(prior_schema),
                    json.dumps(new_schema),
                    snapshot_id_before,
                    snapshot_id_after,
                    notes,
                    utc_now_iso(),
                ),
            )
        return evo_id

    def list_schema_history(self, *, limit: int = 50) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM lakehouse_schema_history ORDER BY created_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]

    def record_benchmark(self, benchmark_payload: dict[str, Any]) -> str:
        bench_id = f"bench-{uuid.uuid4().hex[:10]}"
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO lakehouse_benchmarks (
                    benchmark_id, orders_count, customers_count, warmup_runs,
                    measured_trials, duckdb_avg_seconds, duckdb_median_seconds,
                    duckdb_throughput_rps, spark_avg_seconds, spark_median_seconds,
                    spark_throughput_rps, spark_partitions, duckdb_rows_out, spark_rows_out,
                    reconciliation_passed, peak_python_rss_mb, report_path,
                    details_json, created_timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    bench_id,
                    int(benchmark_payload["orders_count"]),
                    int(benchmark_payload["customers_count"]),
                    int(benchmark_payload["warmup_runs"]),
                    int(benchmark_payload["measured_trials"]),
                    float(benchmark_payload["duckdb_avg_seconds"]),
                    float(benchmark_payload["duckdb_median_seconds"]),
                    float(benchmark_payload["duckdb_throughput_rps"]),
                    float(benchmark_payload["spark_avg_seconds"]),
                    float(benchmark_payload["spark_median_seconds"]),
                    float(benchmark_payload["spark_throughput_rps"]),
                    int(benchmark_payload.get("spark_partitions", 0)),
                    int(benchmark_payload.get("duckdb_rows_out", 0)),
                    int(benchmark_payload.get("spark_rows_out", 0)),
                    1 if benchmark_payload.get("reconciliation_passed") else 0,
                    float(benchmark_payload.get("peak_python_rss_mb", 0.0)),
                    benchmark_payload.get("report_path"),
                    json.dumps(benchmark_payload),
                    utc_now_iso(),
                ),
            )
        return bench_id

    def list_benchmarks(self, *, limit: int = 20) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM lakehouse_benchmarks ORDER BY created_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        out = []
        for r in rows:
            item = dict(r)
            item["details"] = json.loads(item.get("details_json") or "{}")
            out.append(item)
        return out
