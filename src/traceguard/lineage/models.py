"""Pydantic domain models for dataset, runtime, column, and impact lineage."""

from __future__ import annotations

from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class VersionStatus(StrEnum):
    """Lifecycle quality state for produced dataset versions."""

    VALID = "VALID"
    INVALID = "INVALID"
    PARTIAL = "PARTIAL"
    QUARANTINED = "QUARANTINED"


class EdgeOrigin(StrEnum):
    """Distinguishes static YAML declarations from runtime-observed lineage."""

    DECLARED = "DECLARED"
    OBSERVED = "OBSERVED"
    DECLARED_AND_OBSERVED = "DECLARED_AND_OBSERVED"


class OperationalImpactStatus(StrEnum):
    """Operational execution status distinct from downstream dataset corruption."""

    PIPELINE_FAILED = "PIPELINE_FAILED"
    DEPENDENCY_BLOCKED = "DEPENDENCY_BLOCKED"
    OUTPUT_NOT_REFRESHED = "OUTPUT_NOT_REFRESHED"
    OPERATIONAL_NORMAL = "OPERATIONAL_NORMAL"
    NONE = "NONE"


class ImpactClassification(StrEnum):
    """Evidence-backed classification of downstream impact severity."""

    POTENTIALLY_IMPACTED = "POTENTIALLY_IMPACTED"
    CONFIRMED_IMPACTED = "CONFIRMED_IMPACTED"
    VALIDATED_RECOVERED = "VALIDATED_RECOVERED"
    UNKNOWN_IMPACT = "UNKNOWN_IMPACT"


class LineageDatasetRecord(BaseModel):
    """Registered dataset node in SQLite."""

    dataset_id: str
    dataset_name: str
    canonical_path: str
    storage_layer: str
    file_format: str
    schema_fingerprint: str | None = None
    detected_columns: list[str] = Field(default_factory=list)
    column_types: dict[str, str] = Field(default_factory=dict)
    row_count: int | None = None
    business_output: bool = False
    business_data_provenance: str = "SYNTHETIC_DEMO"
    is_declared: bool = False
    registration_timestamp: str
    last_updated_timestamp: str


class LineagePipelineRunRecord(BaseModel):
    """Runtime execution metadata recorded in ``lineage_pipeline_runs``."""

    lineage_run_id: str
    run_id: str
    pipeline_name: str
    execution_status: str
    execution_start: str
    execution_end: str | None = None
    execution_provenance: str = "OBSERVED_LOCAL_EXECUTION"
    business_data_provenance: str = "SYNTHETIC_DEMO"
    injected_fault: str | None = None
    error_message: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class LineageDatasetVersionRecord(BaseModel):
    """Immutable snapshot of a dataset produced (or failed) during a pipeline run."""

    dataset_version_id: str
    dataset_id: str
    producing_pipeline: str
    producing_run_id: str
    lineage_run_id: str | None = None
    created_timestamp: str
    record_count: int = 0
    schema_fingerprint: str | None = None
    content_fingerprint: str | None = None
    version_status: VersionStatus = VersionStatus.VALID
    execution_provenance: str = "OBSERVED_LOCAL_EXECUTION"
    business_data_provenance: str = "SYNTHETIC_DEMO"
    file_path: str
    notes: str | None = None


class LineageInputRecord(BaseModel):
    """Input dataset and exact version consumed by a pipeline run."""

    lineage_run_id: str
    run_id: str
    pipeline_name: str
    dataset_id: str
    dataset_version_id: str | None = None
    input_path: str
    record_count: int | None = None
    schema_fingerprint: str | None = None
    is_staged_override: bool = False


class LineageOutputRecord(BaseModel):
    """Output dataset and version emitted by a pipeline run."""

    lineage_run_id: str
    run_id: str
    pipeline_name: str
    dataset_id: str
    dataset_version_id: str
    output_path: str
    record_count: int = 0
    schema_fingerprint: str | None = None
    version_status: VersionStatus = VersionStatus.VALID


class LineageEdgeRecord(BaseModel):
    """Directed graph edge connecting datasets and pipelines."""

    edge_id: str
    source_node_id: str
    source_node_type: str
    target_node_id: str
    target_node_type: str
    pipeline_name: str
    relationship_type: str
    origin: EdgeOrigin = EdgeOrigin.DECLARED
    first_seen_at: str
    last_seen_at: str


class LineageColumnMappingRecord(BaseModel):
    """Column-to-column transformation mapping with code/runtime evidence."""

    mapping_id: str
    source_dataset: str
    source_column: str
    target_dataset: str
    target_column: str
    transformation_type: str
    transformation_expression: str = ""
    pipeline_name: str
    evidence_source: str
    origin: EdgeOrigin = EdgeOrigin.DECLARED
    updated_at: str


class LineageImpactItem(BaseModel):
    """Individual downstream dataset, pipeline, or business output impact finding."""

    asset_id: str
    asset_type: str
    operational_status: OperationalImpactStatus = OperationalImpactStatus.NONE
    dataset_validity: str | None = None
    is_stale: bool = False
    preserved_valid_version_id: str | None = None
    impact_classification: ImpactClassification
    dependency_origin: str
    impact_depth: int
    dependency_path: str
    latest_version_id: str | None = None
    latest_version_status: str | None = None
    explanation: str


class LineageImpactSnapshot(BaseModel):
    """Complete impact analysis snapshot for a dataset, pipeline, run, incident, or column."""

    snapshot_id: str
    root_asset_id: str
    root_asset_type: str
    root_run_id: str | None = None
    incident_id: str | None = None
    direct_downstream_datasets: list[str] = Field(default_factory=list)
    transitive_downstream_datasets: list[str] = Field(default_factory=list)
    affected_pipelines: list[str] = Field(default_factory=list)
    affected_business_outputs: list[str] = Field(default_factory=list)
    affected_columns: list[str] = Field(default_factory=list)
    historical_versions: list[dict[str, Any]] = Field(default_factory=list)
    dependency_paths: list[str] = Field(default_factory=list)
    max_impact_depth: int = 0
    impacted_items: list[LineageImpactItem] = Field(default_factory=list)
    execution_provenance: str = "OBSERVED_LOCAL_EXECUTION"
    business_data_provenance: str = "SYNTHETIC_DEMO"
    created_at: str


class LineageIncidentImpactRecord(BaseModel):
    """SQLite association linking an operational incident with an impacted downstream asset."""

    impact_record_id: str
    snapshot_id: str
    incident_id: str
    root_pipeline_name: str
    root_run_id: str
    impacted_asset_id: str
    impacted_asset_type: str
    operational_status: OperationalImpactStatus = OperationalImpactStatus.NONE
    dataset_validity: str | None = None
    is_stale: bool = False
    preserved_valid_version_id: str | None = None
    impact_classification: ImpactClassification
    dependency_origin: str
    impact_depth: int
    dependency_path: str
    dataset_version_id: str | None = None
    explanation: str
    execution_provenance: str = "OBSERVED_LOCAL_EXECUTION"
    business_data_provenance: str = "SYNTHETIC_DEMO"
    created_at: str
