"""Pipeline execution monitoring, quality recording, and incident creation."""

from __future__ import annotations

import logging
import sqlite3
import time
import uuid
from datetime import UTC, datetime
from typing import Any

from traceguard.metadata.database import sqlite_connection
from traceguard.metadata.repository import (
    IncidentRecord,
    MetadataRepository,
    PipelineRunRecord,
)
from traceguard.monitoring.logger import log_event
from traceguard.quality.models import CheckStatus, QualityReport
from traceguard.streaming.models import EventType
from traceguard.streaming.service import emit_traceguard_event


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _derive_incident_type(report: QualityReport, injected_fault: str | None) -> str:
    if injected_fault:
        return injected_fault.upper()
    failed_names = {c.check_name for c in report.failed_checks}
    if "schema_validation" in failed_names or "data_types" in failed_names:
        return "SCHEMA_DRIFT"
    if "null_percentage" in failed_names:
        return "NULL_SPIKE"
    if "duplicate_percentage" in failed_names or "unique_identifier" in failed_names:
        return "DUPLICATE_BURST"
    if "record_count" in failed_names:
        return "VOLUME_DROP"
    return "QUALITY_FAILURE"


class PipelineMonitor:
    """Coordinates run lifecycle tracking, SQLite persistence, and incidents."""

    def __init__(
        self,
        repository: MetadataRepository,
        logger: logging.Logger,
        config: Any | None = None,
    ) -> None:
        self.repository = repository
        self.logger = logger
        self.config = config
        self._start_perf: dict[str, float] = {}

    def start_run(
        self,
        pipeline_name: str,
        *,
        injected_fault: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> PipelineRunRecord:
        """Create and persist a new RUNNING pipeline execution record."""
        run_id = f"run-{uuid.uuid4().hex[:12]}"
        self._start_perf[run_id] = time.perf_counter()
        run = PipelineRunRecord(
            run_id=run_id,
            pipeline_name=pipeline_name,
            execution_status="RUNNING",
            start_timestamp=_utc_now(),
            injected_fault=injected_fault,
            execution_metadata=metadata or {},
        )
        with sqlite_connection(self.repository.db_path) as conn:
            self.repository.create_pipeline_run(run, conn=conn)
            emit_traceguard_event(
                self.config,
                event_type=EventType.PIPELINE_RUN_STARTED,
                event_source="traceguard.monitoring.tracker",
                traceguard_run_id=run_id,
                pipeline_name=pipeline_name,
                correlation_id=run_id,
                payload={"pipeline_name": pipeline_name, "injected_fault": injected_fault},
                conn=conn,
            )
        log_event(
            self.logger,
            logging.INFO,
            "Pipeline run started",
            run_id=run_id,
            pipeline_name=pipeline_name,
            injected_fault=injected_fault,
        )
        return run

    def finish_with_quality_report(
        self,
        run: PipelineRunRecord,
        report: QualityReport,
        *,
        records_read: int,
        records_written: int,
        extra_metadata: dict[str, Any] | None = None,
    ) -> PipelineRunRecord:
        """Persist quality checks, finalize run status, and open incidents on failures."""
        started_at = self._start_perf.pop(run.run_id, time.perf_counter())
        duration = round(time.perf_counter() - started_at, 4)
        checks_payload = [c.model_dump() for c in report.checks]
        overall = report.overall_status
        if overall == CheckStatus.FAIL:
            exec_status = "FAILED"
        elif overall == CheckStatus.WARNING:
            exec_status = "WARNING"
        else:
            exec_status = "SUCCESS"

        failed_messages = [
            f"{c.check_name}: {c.failure_message or c.observed_value}"
            for c in report.failed_checks
        ]
        warning_messages = [
            f"{c.check_name}: {c.failure_message or c.observed_value}"
            for c in report.warning_checks
        ]
        error_message = "; ".join(failed_messages) if failed_messages else (
            "; ".join(warning_messages) if warning_messages else None
        )

        merged_metadata = dict(run.execution_metadata)
        if extra_metadata:
            merged_metadata.update(extra_metadata)

        updated = run.model_copy(
            update={
                "execution_status": exec_status,
                "end_timestamp": _utc_now(),
                "execution_duration": duration,
                "records_read": records_read,
                "records_written": records_written,
                "number_of_invalid_records": report.invalid_records_count,
                "duplicate_percentage": report.duplicate_percentage,
                "null_percentage": report.null_percentage,
                "schema_fingerprint": report.schema_fingerprint,
                "error_message": error_message,
                "execution_metadata": merged_metadata,
            }
        )
        dataset_name = report.checks[0].dataset_name if report.checks else run.pipeline_name

        # Atomic SQLite transaction binding quality checks, run status, incident, and outbox rows
        with sqlite_connection(self.repository.db_path) as conn:
            self.repository.record_quality_results(run.run_id, checks_payload, conn=conn)
            self.repository.complete_pipeline_run(updated, conn=conn)

            if overall == CheckStatus.FAIL:
                emit_traceguard_event(
                    self.config,
                    event_type=EventType.QUALITY_CHECK_FAILED,
                    event_source="traceguard.monitoring.tracker",
                    traceguard_run_id=run.run_id,
                    pipeline_name=run.pipeline_name,
                    correlation_id=run.run_id,
                    payload={
                        "dataset_name": dataset_name,
                        "failed_checks": [c.check_name for c in report.failed_checks],
                        "invalid_records_count": report.invalid_records_count,
                        "null_percentage": report.null_percentage,
                        "duplicate_percentage": report.duplicate_percentage,
                    },
                    conn=conn,
                )
                emit_traceguard_event(
                    self.config,
                    event_type=EventType.PIPELINE_RUN_FAILED,
                    event_source="traceguard.monitoring.tracker",
                    traceguard_run_id=run.run_id,
                    pipeline_name=run.pipeline_name,
                    correlation_id=run.run_id,
                    payload={
                        "error_message": error_message or f"Quality failure in {run.pipeline_name}",
                        "execution_duration": duration,
                        "records_read": records_read,
                        "records_written": records_written,
                    },
                    conn=conn,
                )
            else:
                emit_traceguard_event(
                    self.config,
                    event_type=EventType.QUALITY_CHECK_COMPLETED,
                    event_source="traceguard.monitoring.tracker",
                    traceguard_run_id=run.run_id,
                    pipeline_name=run.pipeline_name,
                    correlation_id=run.run_id,
                    payload={
                        "dataset_name": dataset_name,
                        "overall_status": overall.value,
                        "checks_count": len(report.checks),
                    },
                    conn=conn,
                )
                emit_traceguard_event(
                    self.config,
                    event_type=EventType.PIPELINE_RUN_COMPLETED,
                    event_source="traceguard.monitoring.tracker",
                    traceguard_run_id=run.run_id,
                    pipeline_name=run.pipeline_name,
                    correlation_id=run.run_id,
                    payload={
                        "execution_status": exec_status,
                        "records_read": records_read,
                        "records_written": records_written,
                        "execution_duration": duration,
                    },
                    conn=conn,
                )

            if exec_status == "FAILED":
                incident_type = _derive_incident_type(report, run.injected_fault)
                severity = "CRITICAL" if len(report.failed_checks) >= 2 else "HIGH"
                evidence = {
                    "injected_fault": run.injected_fault,
                    "schema_fingerprint": report.schema_fingerprint,
                    "records_read": records_read,
                    "records_written": records_written,
                    "invalid_records_count": report.invalid_records_count,
                    "null_percentage": report.null_percentage,
                    "duplicate_percentage": report.duplicate_percentage,
                    "failed_checks": [c.model_dump() for c in report.failed_checks],
                }
                if "fault_evidence_path" in merged_metadata:
                    evidence["fault_evidence_path"] = merged_metadata["fault_evidence_path"]
                self._open_incident(
                    pipeline_name=run.pipeline_name,
                    run_id=run.run_id,
                    incident_type=incident_type,
                    severity=severity,
                    description=error_message or f"Quality failure in {run.pipeline_name}",
                    evidence=evidence,
                    conn=conn,
                )

        log_level = logging.ERROR if exec_status == "FAILED" else (
            logging.WARNING if exec_status == "WARNING" else logging.INFO
        )
        log_event(
            self.logger,
            log_level,
            "Pipeline run completed",
            run_id=updated.run_id,
            pipeline_name=updated.pipeline_name,
            execution_status=updated.execution_status,
            duration_sec=updated.execution_duration,
            records_read=records_read,
            records_written=records_written,
            invalid_records=report.invalid_records_count,
        )
        return updated

    def fail_run(
        self,
        run: PipelineRunRecord,
        error_message: str,
        *,
        incident_type: str = "EXECUTION_FAILURE",
        severity: str = "HIGH",
        records_read: int = 0,
        schema_fingerprint: str | None = None,
        evidence: dict[str, Any] | None = None,
        extra_metadata: dict[str, Any] | None = None,
    ) -> PipelineRunRecord:
        """Mark a pipeline run FAILED due to an exception or blocked dependency."""
        started_at = self._start_perf.pop(run.run_id, time.perf_counter())
        duration = round(time.perf_counter() - started_at, 4)
        merged_metadata = dict(run.execution_metadata)
        if extra_metadata:
            merged_metadata.update(extra_metadata)

        updated = run.model_copy(
            update={
                "execution_status": "FAILED",
                "end_timestamp": _utc_now(),
                "execution_duration": duration,
                "records_read": records_read,
                "records_written": 0,
                "schema_fingerprint": schema_fingerprint,
                "error_message": error_message,
                "execution_metadata": merged_metadata,
            }
        )
        with sqlite_connection(self.repository.db_path) as conn:
            self.repository.complete_pipeline_run(updated, conn=conn)
            emit_traceguard_event(
                self.config,
                event_type=EventType.PIPELINE_RUN_FAILED,
                event_source="traceguard.monitoring.tracker",
                traceguard_run_id=updated.run_id,
                pipeline_name=updated.pipeline_name,
                correlation_id=updated.run_id,
                payload={
                    "error_message": error_message,
                    "incident_type": incident_type,
                    "execution_duration": duration,
                    "records_read": records_read,
                },
                conn=conn,
            )
            self._open_incident(
                pipeline_name=run.pipeline_name,
                run_id=run.run_id,
                incident_type=incident_type,
                severity=severity,
                description=error_message,
                evidence=evidence or {"error_message": error_message},
                conn=conn,
            )
        log_event(
            self.logger,
            logging.ERROR,
            "Pipeline run failed",
            run_id=updated.run_id,
            pipeline_name=updated.pipeline_name,
            incident_type=incident_type,
            error_message=error_message,
        )
        return updated

    def _open_incident(
        self,
        *,
        pipeline_name: str,
        run_id: str,
        incident_type: str,
        severity: str,
        description: str,
        evidence: dict[str, Any],
        conn: sqlite3.Connection | None = None,
    ) -> IncidentRecord:
        incident = IncidentRecord(
            incident_id=f"inc-{uuid.uuid4().hex[:10]}",
            pipeline_name=pipeline_name,
            run_id=run_id,
            incident_type=incident_type,
            severity=severity,
            description=description,
            observed_at=_utc_now(),
            incident_status="OPEN",
            evidence=evidence,
        )
        if conn is not None:
            self.repository.create_incident(incident, conn=conn)
            emit_traceguard_event(
                self.config,
                event_type=EventType.INCIDENT_CREATED,
                event_source="traceguard.monitoring.tracker",
                traceguard_run_id=run_id,
                pipeline_name=pipeline_name,
                incident_id=incident.incident_id,
                correlation_id=run_id,
                payload={
                    "incident_id": incident.incident_id,
                    "incident_type": incident_type,
                    "severity": severity,
                    "run_id": run_id,
                },
                conn=conn,
            )
            return incident

        with sqlite_connection(self.repository.db_path) as owned_conn:
            self.repository.create_incident(incident, conn=owned_conn)
            emit_traceguard_event(
                self.config,
                event_type=EventType.INCIDENT_CREATED,
                event_source="traceguard.monitoring.tracker",
                traceguard_run_id=run_id,
                pipeline_name=pipeline_name,
                incident_id=incident.incident_id,
                correlation_id=run_id,
                payload={
                    "incident_id": incident.incident_id,
                    "incident_type": incident_type,
                    "severity": severity,
                    "run_id": run_id,
                },
                conn=owned_conn,
            )
        return incident
