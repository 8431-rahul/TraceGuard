"""Runtime lineage capture, dataset versioning, OpenLineage emission, and incident sync."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.column_lineage import ColumnLineageService
from traceguard.lineage.impact_analyzer import ImpactAnalyzer
from traceguard.lineage.models import (
    EdgeOrigin,
    LineageDatasetVersionRecord,
    LineageEdgeRecord,
    LineageInputRecord,
    LineageOutputRecord,
    LineagePipelineRunRecord,
    VersionStatus,
)
from traceguard.lineage.openlineage import OpenLineageEmitter
from traceguard.lineage.registry import (
    DatasetRegistry,
    _edge_id,
    compute_file_fingerprint,
    inspect_dataset_file,
    normalize_canonical_path,
)
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.repository import MetadataRepository, PipelineRunRecord
from traceguard.streaming.models import EventType
from traceguard.streaming.service import emit_traceguard_event


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


@dataclass(frozen=True)
class RuntimeInputSpec:
    """Input dataset reference inspected before executing a pipeline."""

    dataset_id: str
    path: Path
    storage_layer: str
    is_staged_override: bool = False


@dataclass(frozen=True)
class RuntimeOutputSpec:
    """Output dataset produced (or attempted) during pipeline execution."""

    dataset_id: str
    path: Path
    storage_layer: str
    record_count: int
    version_status: VersionStatus
    relationship_type: str = "PRODUCES"
    business_output: bool = False
    notes: str | None = None


class LineageService:
    """Coordinates dataset registration, runtime lineage capture, versioning, and events."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.repo = LineageMetadataRepository(config.storage.metadata_db)
        self.meta_repo = MetadataRepository(config.storage.metadata_db)
        self.registry = DatasetRegistry(config, self.repo)
        self.column_service = ColumnLineageService(config, self.repo)
        self.impact_analyzer = ImpactAnalyzer(config, self.repo, self.meta_repo)
        self.ol_emitter = OpenLineageEmitter(config)

    def prepare_static_lineage(self, *, include_staging: bool = False) -> None:
        """Discover datasets and sync declared graph edges + code-backed column mappings."""
        self.registry.discover_and_register_all(include_staging=include_staging)
        self.column_service.sync_declared_mappings()

    def begin_run(
        self,
        run: PipelineRunRecord,
        *,
        inputs: list[RuntimeInputSpec],
    ) -> tuple[str, dict[str, Any]]:
        """Persist ``RUNNING`` lineage metadata, record resolved inputs, and emit ``START``."""
        lineage_run_id = f"lrun-{uuid.uuid4().hex[:12]}"
        exec_prov = (
            self.config.anomaly_config.provenance.execution_observation_provenance.value
        )
        biz_prov = self.config.anomaly_config.provenance.business_data_provenance.value

        self.repo.upsert_pipeline_run(
            LineagePipelineRunRecord(
                lineage_run_id=lineage_run_id,
                run_id=run.run_id,
                pipeline_name=run.pipeline_name,
                execution_status="RUNNING",
                execution_start=run.start_timestamp,
                execution_provenance=exec_prov,
                business_data_provenance=biz_prov,
                injected_fault=run.injected_fault,
                metadata=run.execution_metadata,
            )
        )

        input_columns_by_ds: dict[str, list[str]] = {}
        ol_inputs: list[dict[str, Any]] = []
        now = _utc_now()

        for spec in inputs:
            ds_rec, _ = self.registry.register_dataset_path(
                spec.path if not spec.is_staged_override else (
                    self.config.project_root
                    / self.config.lineage_config.datasets[spec.dataset_id].path
                    if spec.dataset_id in self.config.lineage_config.datasets
                    else spec.path
                ),
                storage_layer=spec.storage_layer,
                dataset_id=spec.dataset_id,
            )
            inspected = inspect_dataset_file(spec.path)
            latest_valid = self.repo.get_latest_valid_version(spec.dataset_id)
            input_version_id = (
                str(latest_valid["dataset_version_id"])
                if (latest_valid is not None and not spec.is_staged_override)
                else None
            )
            in_path_str = normalize_canonical_path(spec.path, self.config.project_root)

            self.repo.record_input(
                LineageInputRecord(
                    lineage_run_id=lineage_run_id,
                    run_id=run.run_id,
                    pipeline_name=run.pipeline_name,
                    dataset_id=spec.dataset_id,
                    dataset_version_id=input_version_id,
                    input_path=in_path_str,
                    record_count=inspected.row_count,
                    schema_fingerprint=inspected.schema_fingerprint,
                    is_staged_override=spec.is_staged_override,
                )
            )
            ds_node = f"dataset:{spec.dataset_id}"
            pipe_node = f"pipeline:{run.pipeline_name}"
            self.repo.upsert_edge(
                LineageEdgeRecord(
                    edge_id=_edge_id(ds_node, pipe_node, "CONSUMES"),
                    source_node_id=ds_node,
                    source_node_type="DATASET",
                    target_node_id=pipe_node,
                    target_node_type="PIPELINE",
                    pipeline_name=run.pipeline_name,
                    relationship_type="CONSUMES",
                    origin=EdgeOrigin.OBSERVED,
                    first_seen_at=now,
                    last_seen_at=now,
                )
            )
            cols = inspected.columns or ds_rec.detected_columns
            col_types = inspected.column_types or ds_rec.column_types
            input_columns_by_ds[spec.dataset_id] = cols
            ol_inputs.append(
                {
                    "dataset_id": spec.dataset_id,
                    "column_types": col_types,
                    "record_count": inspected.row_count,
                    "version_meta": latest_valid,
                }
            )

        self.ol_emitter.emit_event(
            event_type="START",
            pipeline_name=run.pipeline_name,
            run_id=run.run_id,
            lineage_run_id=lineage_run_id,
            event_time=run.start_timestamp,
            inputs=ol_inputs,
            execution_provenance=exec_prov,
            business_data_provenance=biz_prov,
            injected_fault=run.injected_fault,
        )
        return lineage_run_id, {
            "input_columns_by_ds": input_columns_by_ds,
            "ol_inputs": ol_inputs,
        }

    def finish_run(
        self,
        run: PipelineRunRecord,
        *,
        lineage_run_id: str,
        begin_ctx: dict[str, Any],
        outputs: list[RuntimeOutputSpec],
    ) -> list[LineageDatasetVersionRecord]:
        """Record produced dataset versions, runtime edges/columns, OL event, & incident impact."""
        exec_prov = (
            self.config.anomaly_config.provenance.execution_observation_provenance.value
        )
        biz_prov = self.config.anomaly_config.provenance.business_data_provenance.value
        finished_ts = run.end_timestamp or _utc_now()

        self.repo.upsert_pipeline_run(
            LineagePipelineRunRecord(
                lineage_run_id=lineage_run_id,
                run_id=run.run_id,
                pipeline_name=run.pipeline_name,
                execution_status=run.execution_status,
                execution_start=run.start_timestamp,
                execution_end=finished_ts,
                execution_provenance=exec_prov,
                business_data_provenance=biz_prov,
                injected_fault=run.injected_fault,
                error_message=run.error_message,
                metadata=run.execution_metadata,
            )
        )

        created_versions: list[LineageDatasetVersionRecord] = []
        output_columns_by_ds: dict[str, list[str]] = {}
        ol_outputs: list[dict[str, Any]] = []
        pipe_node = f"pipeline:{run.pipeline_name}"

        for out in outputs:
            if not out.path.is_file():
                continue
            ds_rec, _ = self.registry.register_dataset_path(
                out.path,
                storage_layer=out.storage_layer,
                dataset_id=out.dataset_id,
                business_output=out.business_output,
            )
            inspected = inspect_dataset_file(out.path)
            content_fp = inspected.content_fingerprint or compute_file_fingerprint(out.path)
            schema_fp = inspected.schema_fingerprint or run.schema_fingerprint
            ver_id = f"ver-{uuid.uuid4().hex[:12]}"
            out_path_str = normalize_canonical_path(out.path, self.config.project_root)

            ver_record = LineageDatasetVersionRecord(
                dataset_version_id=ver_id,
                dataset_id=out.dataset_id,
                producing_pipeline=run.pipeline_name,
                producing_run_id=run.run_id,
                lineage_run_id=lineage_run_id,
                created_timestamp=finished_ts,
                record_count=out.record_count,
                schema_fingerprint=schema_fp,
                content_fingerprint=content_fp,
                version_status=out.version_status,
                execution_provenance=exec_prov,
                business_data_provenance=biz_prov,
                file_path=out_path_str,
                notes=out.notes,
            )
            self.repo.record_dataset_version(ver_record)
            created_versions.append(ver_record)
            emit_traceguard_event(
                self.config,
                event_type=EventType.DATASET_VERSION_CREATED,
                event_source="traceguard.lineage.service",
                traceguard_run_id=run.run_id,
                pipeline_name=run.pipeline_name,
                dataset_id=out.dataset_id,
                execution_provenance=exec_prov,
                business_data_provenance=biz_prov,
                correlation_id=run.run_id,
                payload={
                    "dataset_id": out.dataset_id,
                    "dataset_version_id": ver_id,
                    "version_status": out.version_status.value,
                    "record_count": out.record_count,
                },
            )

            self.repo.record_output(
                LineageOutputRecord(
                    lineage_run_id=lineage_run_id,
                    run_id=run.run_id,
                    pipeline_name=run.pipeline_name,
                    dataset_id=out.dataset_id,
                    dataset_version_id=ver_id,
                    output_path=out_path_str,
                    record_count=out.record_count,
                    schema_fingerprint=schema_fp,
                    version_status=out.version_status,
                )
            )

            ds_node = f"dataset:{out.dataset_id}"
            self.repo.upsert_edge(
                LineageEdgeRecord(
                    edge_id=_edge_id(pipe_node, ds_node, out.relationship_type),
                    source_node_id=pipe_node,
                    source_node_type="PIPELINE",
                    target_node_id=ds_node,
                    target_node_type="DATASET",
                    pipeline_name=run.pipeline_name,
                    relationship_type=out.relationship_type,
                    origin=EdgeOrigin.OBSERVED,
                    first_seen_at=finished_ts,
                    last_seen_at=finished_ts,
                )
            )
            cols = inspected.columns or ds_rec.detected_columns
            col_types = inspected.column_types or ds_rec.column_types
            output_columns_by_ds[out.dataset_id] = cols
            ol_outputs.append(
                {
                    "dataset_id": out.dataset_id,
                    "column_types": col_types,
                    "record_count": out.record_count,
                    "version_meta": ver_record.model_dump(),
                }
            )

        if output_columns_by_ds:
            self.column_service.record_runtime_column_observations(
                pipeline_name=run.pipeline_name,
                input_columns_by_dataset=begin_ctx.get("input_columns_by_ds", {}),
                output_columns_by_dataset=output_columns_by_ds,
            )

        ol_type = "FAIL" if run.execution_status == "FAILED" else "COMPLETE"
        self.ol_emitter.emit_event(
            event_type=ol_type,
            pipeline_name=run.pipeline_name,
            run_id=run.run_id,
            lineage_run_id=lineage_run_id,
            event_time=finished_ts,
            inputs=begin_ctx.get("ol_inputs", []),
            outputs=ol_outputs,
            execution_provenance=exec_prov,
            business_data_provenance=biz_prov,
            injected_fault=run.injected_fault,
            error_message=run.error_message,
        )

        # Link any incidents recorded for this run with downstream impact snapshots
        for inc in self.meta_repo.list_incidents(limit=100):
            if inc["run_id"] == run.run_id:
                self.impact_analyzer.associate_incident_with_impact(inc)

        return created_versions
