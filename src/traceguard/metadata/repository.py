"""Parameterized SQLite repository for operational metadata and incidents."""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from traceguard.config.models import PipelineConfig
from traceguard.metadata.database import initialize_database, sqlite_connection


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(UTC).isoformat()


class PipelineRunRecord(BaseModel):
    """Structured record of a pipeline execution."""

    run_id: str
    pipeline_name: str
    execution_status: str
    start_timestamp: str
    end_timestamp: str | None = None
    execution_duration: float | None = None
    records_read: int = 0
    records_written: int = 0
    number_of_invalid_records: int = 0
    duplicate_percentage: float = 0.0
    null_percentage: float = 0.0
    schema_fingerprint: str | None = None
    injected_fault: str | None = None
    error_message: str | None = None
    execution_metadata: dict[str, Any] = Field(default_factory=dict)


class IncidentRecord(BaseModel):
    """Structured operational incident created from a pipeline or quality failure."""

    incident_id: str
    pipeline_name: str
    run_id: str
    incident_type: str
    severity: str
    description: str
    observed_at: str
    incident_status: str = "OPEN"
    evidence: dict[str, Any] = Field(default_factory=dict)


class MetadataRepository:
    """Operational metadata repository backed by SQLite."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        initialize_database(self.db_path)

    def upsert_pipeline_definitions(self, pipelines: dict[str, PipelineConfig]) -> None:
        """Persist or update configured pipeline definitions."""
        now = utc_now_iso()
        sql = """
            INSERT INTO pipeline_definitions (
                pipeline_name, dataset_name, description, depends_on_json, config_json, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(pipeline_name) DO UPDATE SET
                dataset_name = excluded.dataset_name,
                description = excluded.description,
                depends_on_json = excluded.depends_on_json,
                config_json = excluded.config_json,
                updated_at = excluded.updated_at
        """
        with sqlite_connection(self.db_path) as conn:
            for name, cfg in pipelines.items():
                conn.execute(
                    sql,
                    (
                        name,
                        cfg.dataset_name,
                        cfg.description,
                        json.dumps(cfg.depends_on),
                        cfg.model_dump_json(),
                        now,
                    ),
                )

    def list_pipeline_definitions(self) -> list[dict[str, Any]]:
        """Return all registered pipeline definitions."""
        sql = """
            SELECT
                pipeline_name, dataset_name, description,
                depends_on_json, config_json, updated_at
            FROM pipeline_definitions
            ORDER BY pipeline_name ASC
        """
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql).fetchall()
        results: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["depends_on"] = json.loads(item["depends_on_json"])
            results.append(item)
        return results

    def create_pipeline_run(
        self,
        run: PipelineRunRecord,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> None:
        """Insert a new pipeline run (typically in RUNNING status)."""
        sql = """
            INSERT INTO pipeline_runs (
                run_id, pipeline_name, execution_status, start_timestamp, end_timestamp,
                execution_duration, records_read, records_written, number_of_invalid_records,
                duplicate_percentage, null_percentage, schema_fingerprint, injected_fault,
                error_message, execution_metadata
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        params = (
            run.run_id,
            run.pipeline_name,
            run.execution_status,
            run.start_timestamp,
            run.end_timestamp,
            run.execution_duration,
            run.records_read,
            run.records_written,
            run.number_of_invalid_records,
            run.duplicate_percentage,
            run.null_percentage,
            run.schema_fingerprint,
            run.injected_fault,
            run.error_message,
            json.dumps(run.execution_metadata),
        )
        if conn is not None:
            conn.execute(sql, params)
            return
        with sqlite_connection(self.db_path) as owned_conn:
            owned_conn.execute(sql, params)

    def complete_pipeline_run(
        self,
        run: PipelineRunRecord,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> None:
        """Update an existing pipeline run with final metrics and status."""
        sql = """
            UPDATE pipeline_runs
            SET
                execution_status = ?,
                end_timestamp = ?,
                execution_duration = ?,
                records_read = ?,
                records_written = ?,
                number_of_invalid_records = ?,
                duplicate_percentage = ?,
                null_percentage = ?,
                schema_fingerprint = ?,
                injected_fault = ?,
                error_message = ?,
                execution_metadata = ?
            WHERE run_id = ?
        """
        params = (
            run.execution_status,
            run.end_timestamp,
            run.execution_duration,
            run.records_read,
            run.records_written,
            run.number_of_invalid_records,
            run.duplicate_percentage,
            run.null_percentage,
            run.schema_fingerprint,
            run.injected_fault,
            run.error_message,
            json.dumps(run.execution_metadata),
            run.run_id,
        )
        if conn is not None:
            conn.execute(sql, params)
            return
        with sqlite_connection(self.db_path) as owned_conn:
            owned_conn.execute(sql, params)

    def record_quality_results(
        self,
        run_id: str,
        checks: list[dict[str, Any]],
        *,
        conn: sqlite3.Connection | None = None,
    ) -> None:
        """Insert a batch of quality check results for a pipeline run."""
        sql = """
            INSERT INTO quality_results (
                run_id, check_name, dataset_name, check_status,
                observed_value, expected_value, failure_message, executed_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """
        rows = [
            (
                run_id,
                str(check["check_name"]),
                str(check["dataset_name"]),
                str(check["check_status"]),
                str(check["observed_value"]),
                str(check["expected_value"]),
                check.get("failure_message"),
                str(check["executed_at"]),
            )
            for check in checks
        ]
        if conn is not None:
            conn.executemany(sql, rows)
            return
        with sqlite_connection(self.db_path) as owned_conn:
            owned_conn.executemany(sql, rows)

    def create_incident(
        self,
        incident: IncidentRecord,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> None:
        """Persist a new operational incident."""
        sql = """
            INSERT INTO incidents (
                incident_id, pipeline_name, run_id, incident_type,
                severity, description, observed_at, incident_status, evidence_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        params = (
            incident.incident_id,
            incident.pipeline_name,
            incident.run_id,
            incident.incident_type,
            incident.severity,
            incident.description,
            incident.observed_at,
            incident.incident_status,
            json.dumps(incident.evidence),
        )
        if conn is not None:
            conn.execute(sql, params)
            return
        with sqlite_connection(self.db_path) as owned_conn:
            owned_conn.execute(sql, params)

    def list_runs(
        self,
        limit: int = 50,
        pipeline_name: str | None = None,
    ) -> list[dict[str, Any]]:
        """Retrieve recent pipeline runs ordered newest-first."""
        if pipeline_name:
            sql = """
                SELECT * FROM pipeline_runs
                WHERE pipeline_name = ?
                ORDER BY start_timestamp DESC
                LIMIT ?
            """
            params: tuple[Any, ...] = (pipeline_name, limit)
        else:
            sql = """
                SELECT * FROM pipeline_runs
                ORDER BY start_timestamp DESC
                LIMIT ?
            """
            params = (limit,)

        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, params).fetchall()
        results: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            raw_meta = item.get("execution_metadata")
            item["execution_metadata_dict"] = json.loads(raw_meta) if raw_meta else {}
            results.append(item)
        return results

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        """Retrieve a single pipeline run by run_id."""
        sql = "SELECT * FROM pipeline_runs WHERE run_id = ?"
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(sql, (run_id,)).fetchone()
        if row is None:
            return None
        item = dict(row)
        raw_meta = item.get("execution_metadata")
        item["execution_metadata_dict"] = json.loads(raw_meta) if raw_meta else {}
        return item

    def list_quality_results(
        self,
        *,
        run_id: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        """Retrieve quality check results optionally filtered by run_id."""
        if run_id:
            sql = """
                SELECT q.*, r.pipeline_name
                FROM quality_results AS q
                JOIN pipeline_runs AS r ON q.run_id = r.run_id
                WHERE q.run_id = ?
                ORDER BY q.check_id ASC
                LIMIT ?
            """
            params: tuple[Any, ...] = (run_id, limit)
        else:
            sql = """
                SELECT q.*, r.pipeline_name
                FROM quality_results AS q
                JOIN pipeline_runs AS r ON q.run_id = r.run_id
                ORDER BY q.check_id DESC
                LIMIT ?
            """
            params = (limit,)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, params).fetchall()
        return [dict(row) for row in rows]

    def list_incidents(
        self,
        *,
        limit: int = 100,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        """Retrieve recorded incidents ordered newest-first."""
        if status:
            sql = """
                SELECT * FROM incidents
                WHERE incident_status = ?
                ORDER BY observed_at DESC
                LIMIT ?
            """
            params: tuple[Any, ...] = (status, limit)
        else:
            sql = """
                SELECT * FROM incidents
                ORDER BY observed_at DESC
                LIMIT ?
            """
            params = (limit,)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, params).fetchall()
        results: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            raw_ev = item.get("evidence_json")
            item["evidence"] = json.loads(raw_ev) if raw_ev else {}
            results.append(item)
        return results

    def update_incident_status(self, incident_id: str, new_status: str) -> None:
        """Update incident lifecycle status (OPEN, ACKNOWLEDGED, RESOLVED)."""
        sql = "UPDATE incidents SET incident_status = ? WHERE incident_id = ?"
        with sqlite_connection(self.db_path) as conn:
            conn.execute(sql, (new_status, incident_id))

    def get_latest_runs_per_pipeline(self) -> list[dict[str, Any]]:
        """Return the latest execution row per defined pipeline."""
        sql = """
            SELECT
                d.pipeline_name,
                d.dataset_name,
                d.description,
                d.depends_on_json,
                r.run_id,
                r.execution_status,
                r.start_timestamp,
                r.end_timestamp,
                r.execution_duration,
                r.records_read,
                r.records_written,
                r.number_of_invalid_records,
                r.duplicate_percentage,
                r.null_percentage,
                r.injected_fault,
                r.error_message
            FROM pipeline_definitions AS d
            LEFT JOIN pipeline_runs AS r
                ON r.run_id = (
                    SELECT r2.run_id
                    FROM pipeline_runs AS r2
                    WHERE r2.pipeline_name = d.pipeline_name
                    ORDER BY r2.start_timestamp DESC
                    LIMIT 1
                )
            ORDER BY d.pipeline_name ASC
        """
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql).fetchall()
        return [dict(row) for row in rows]

    def get_overview_stats(self) -> dict[str, Any]:
        """Compute aggregate execution counts and success rate across all runs."""
        sql_defs = "SELECT COUNT(*) AS total_pipelines FROM pipeline_definitions"
        sql_runs = """
            SELECT
                COUNT(*) AS total_executions,
                SUM(CASE WHEN execution_status = 'SUCCESS' THEN 1 ELSE 0 END) AS successful,
                SUM(CASE WHEN execution_status = 'FAILED' THEN 1 ELSE 0 END) AS failed,
                SUM(CASE WHEN execution_status = 'WARNING' THEN 1 ELSE 0 END) AS warnings,
                SUM(CASE WHEN execution_status = 'RUNNING' THEN 1 ELSE 0 END) AS running
            FROM pipeline_runs
        """
        with sqlite_connection(self.db_path) as conn:
            total_pipelines = int(conn.execute(sql_defs).fetchone()["total_pipelines"])
            row = conn.execute(sql_runs).fetchone()
        total_exec = int(row["total_executions"] or 0)
        successful = int(row["successful"] or 0)
        failed = int(row["failed"] or 0)
        warnings = int(row["warnings"] or 0)
        running = int(row["running"] or 0)
        completed = successful + failed + warnings
        success_rate = round((successful / completed) * 100.0, 2) if completed > 0 else 0.0
        return {
            "total_pipelines": total_pipelines,
            "total_executions": total_exec,
            "successful_executions": successful,
            "failed_executions": failed,
            "warning_executions": warnings,
            "running_executions": running,
            "success_rate_pct": success_rate,
        }
