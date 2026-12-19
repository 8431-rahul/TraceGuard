"""Parameterized SQLite repository for Phase 3 data lineage, versions, and impact analysis."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from traceguard.lineage.models import (
    EdgeOrigin,
    LineageColumnMappingRecord,
    LineageDatasetRecord,
    LineageDatasetVersionRecord,
    LineageEdgeRecord,
    LineageImpactSnapshot,
    LineageIncidentImpactRecord,
    LineageInputRecord,
    LineageOutputRecord,
    LineagePipelineRunRecord,
    VersionStatus,
)
from traceguard.metadata.database import initialize_database, sqlite_connection


def _merge_origin(existing: str | None, incoming: str) -> str:
    if not existing:
        return incoming
    if existing == EdgeOrigin.DECLARED_AND_OBSERVED or incoming == EdgeOrigin.DECLARED_AND_OBSERVED:
        return EdgeOrigin.DECLARED_AND_OBSERVED.value
    if {existing, incoming} == {EdgeOrigin.DECLARED.value, EdgeOrigin.OBSERVED.value}:
        return EdgeOrigin.DECLARED_AND_OBSERVED.value
    return incoming


class LineageMetadataRepository:
    """SQLite persistence layer for datasets, versions, graphs, columns, and impacts."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        initialize_database(self.db_path)

    # ------------------------------------------------------------------
    # DATASETS
    # ------------------------------------------------------------------
    def upsert_dataset(self, record: LineageDatasetRecord) -> None:
        """Register or update dataset metadata without duplicating canonical entries."""
        sql = """
            INSERT INTO lineage_datasets (
                dataset_id, dataset_name, canonical_path, storage_layer, file_format,
                schema_fingerprint, detected_columns_json, column_types_json, row_count,
                business_output, business_data_provenance, is_declared,
                registration_timestamp, last_updated_timestamp
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(dataset_id) DO UPDATE SET
                dataset_name = excluded.dataset_name,
                canonical_path = excluded.canonical_path,
                storage_layer = excluded.storage_layer,
                file_format = excluded.file_format,
                schema_fingerprint = COALESCE(
                    excluded.schema_fingerprint, lineage_datasets.schema_fingerprint
                ),
                detected_columns_json = CASE
                    WHEN excluded.detected_columns_json != '[]'
                    THEN excluded.detected_columns_json
                    ELSE lineage_datasets.detected_columns_json
                END,
                column_types_json = CASE
                    WHEN excluded.column_types_json != '{}'
                    THEN excluded.column_types_json
                    ELSE lineage_datasets.column_types_json
                END,
                row_count = COALESCE(excluded.row_count, lineage_datasets.row_count),
                business_output = MAX(excluded.business_output, lineage_datasets.business_output),
                business_data_provenance = excluded.business_data_provenance,
                is_declared = MAX(excluded.is_declared, lineage_datasets.is_declared),
                last_updated_timestamp = excluded.last_updated_timestamp
        """
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                sql,
                (
                    record.dataset_id,
                    record.dataset_name,
                    record.canonical_path,
                    record.storage_layer,
                    record.file_format,
                    record.schema_fingerprint,
                    json.dumps(record.detected_columns),
                    json.dumps(record.column_types),
                    record.row_count,
                    1 if record.business_output else 0,
                    record.business_data_provenance,
                    1 if record.is_declared else 0,
                    record.registration_timestamp,
                    record.last_updated_timestamp,
                ),
            )

    def _row_to_dataset(self, row: Any) -> dict[str, Any]:
        item = dict(row)
        item["detected_columns"] = json.loads(item["detected_columns_json"] or "[]")
        item["column_types"] = json.loads(item["column_types_json"] or "{}")
        item["business_output"] = bool(item["business_output"])
        item["is_declared"] = bool(item["is_declared"])
        return item

    def get_dataset(self, dataset_id: str) -> dict[str, Any] | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT * FROM lineage_datasets WHERE dataset_id = ?",
                (dataset_id,),
            ).fetchone()
        return self._row_to_dataset(row) if row is not None else None

    def get_dataset_by_path(self, canonical_path: str) -> dict[str, Any] | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT * FROM lineage_datasets WHERE canonical_path = ?",
                (canonical_path,),
            ).fetchone()
        return self._row_to_dataset(row) if row is not None else None

    def list_datasets(self, storage_layer: str | None = None) -> list[dict[str, Any]]:
        if storage_layer:
            sql = """
                SELECT * FROM lineage_datasets
                WHERE storage_layer = ?
                ORDER BY storage_layer ASC, dataset_id ASC
            """
            params: tuple[Any, ...] = (storage_layer.upper(),)
        else:
            sql = "SELECT * FROM lineage_datasets ORDER BY storage_layer ASC, dataset_id ASC"
            params = ()
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._row_to_dataset(r) for r in rows]

    # ------------------------------------------------------------------
    # PIPELINE RUNS & IO
    # ------------------------------------------------------------------
    def upsert_pipeline_run(self, run: LineagePipelineRunRecord) -> None:
        sql = """
            INSERT INTO lineage_pipeline_runs (
                lineage_run_id, run_id, pipeline_name, execution_status,
                execution_start, execution_end, execution_provenance,
                business_data_provenance, injected_fault, error_message, metadata_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(run_id) DO UPDATE SET
                execution_status = excluded.execution_status,
                execution_end = COALESCE(
                    excluded.execution_end, lineage_pipeline_runs.execution_end
                ),
                injected_fault = COALESCE(
                    excluded.injected_fault, lineage_pipeline_runs.injected_fault
                ),
                error_message = COALESCE(
                    excluded.error_message, lineage_pipeline_runs.error_message
                ),
                metadata_json = excluded.metadata_json
        """
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                sql,
                (
                    run.lineage_run_id,
                    run.run_id,
                    run.pipeline_name,
                    run.execution_status,
                    run.execution_start,
                    run.execution_end,
                    run.execution_provenance,
                    run.business_data_provenance,
                    run.injected_fault,
                    run.error_message,
                    json.dumps(run.metadata),
                ),
            )

    def get_lineage_run_by_run_id(self, run_id: str) -> dict[str, Any] | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT * FROM lineage_pipeline_runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
        if row is None:
            return None
        item = dict(row)
        item["metadata"] = json.loads(item["metadata_json"] or "{}")
        return item

    def list_lineage_runs(
        self,
        *,
        pipeline_name: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        if pipeline_name:
            sql = """
                SELECT * FROM lineage_pipeline_runs
                WHERE pipeline_name = ?
                ORDER BY execution_start DESC
                LIMIT ?
            """
            params: tuple[Any, ...] = (pipeline_name, limit)
        else:
            sql = """
                SELECT * FROM lineage_pipeline_runs
                ORDER BY execution_start DESC
                LIMIT ?
            """
            params = (limit,)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, params).fetchall()
        results: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["metadata"] = json.loads(item["metadata_json"] or "{}")
            results.append(item)
        return results

    def record_input(self, record: LineageInputRecord) -> None:
        sql = """
            INSERT INTO lineage_inputs (
                lineage_run_id, run_id, pipeline_name, dataset_id,
                dataset_version_id, input_path, record_count,
                schema_fingerprint, is_staged_override
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(lineage_run_id, dataset_id) DO UPDATE SET
                dataset_version_id = COALESCE(
                    excluded.dataset_version_id, lineage_inputs.dataset_version_id
                ),
                input_path = excluded.input_path,
                record_count = COALESCE(excluded.record_count, lineage_inputs.record_count),
                schema_fingerprint = COALESCE(
                    excluded.schema_fingerprint, lineage_inputs.schema_fingerprint
                ),
                is_staged_override = excluded.is_staged_override
        """
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                sql,
                (
                    record.lineage_run_id,
                    record.run_id,
                    record.pipeline_name,
                    record.dataset_id,
                    record.dataset_version_id,
                    record.input_path,
                    record.record_count,
                    record.schema_fingerprint,
                    1 if record.is_staged_override else 0,
                ),
            )

    def record_output(self, record: LineageOutputRecord) -> None:
        sql = """
            INSERT INTO lineage_outputs (
                lineage_run_id, run_id, pipeline_name, dataset_id,
                dataset_version_id, output_path, record_count,
                schema_fingerprint, version_status
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(lineage_run_id, dataset_id) DO UPDATE SET
                dataset_version_id = excluded.dataset_version_id,
                output_path = excluded.output_path,
                record_count = excluded.record_count,
                schema_fingerprint = excluded.schema_fingerprint,
                version_status = excluded.version_status
        """
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                sql,
                (
                    record.lineage_run_id,
                    record.run_id,
                    record.pipeline_name,
                    record.dataset_id,
                    record.dataset_version_id,
                    record.output_path,
                    record.record_count,
                    record.schema_fingerprint,
                    record.version_status.value,
                ),
            )

    def list_run_inputs(self, run_id: str) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM lineage_inputs WHERE run_id = ? ORDER BY input_id ASC",
                (run_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    def list_run_outputs(self, run_id: str) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM lineage_outputs WHERE run_id = ? ORDER BY output_id ASC",
                (run_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # DATASET VERSIONS
    # ------------------------------------------------------------------
    def record_dataset_version(self, version: LineageDatasetVersionRecord) -> None:
        sql = """
            INSERT INTO lineage_dataset_versions (
                dataset_version_id, dataset_id, producing_pipeline, producing_run_id,
                lineage_run_id, created_timestamp, record_count, schema_fingerprint,
                content_fingerprint, version_status, execution_provenance,
                business_data_provenance, file_path, notes
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                sql,
                (
                    version.dataset_version_id,
                    version.dataset_id,
                    version.producing_pipeline,
                    version.producing_run_id,
                    version.lineage_run_id,
                    version.created_timestamp,
                    version.record_count,
                    version.schema_fingerprint,
                    version.content_fingerprint,
                    version.version_status.value,
                    version.execution_provenance,
                    version.business_data_provenance,
                    version.file_path,
                    version.notes,
                ),
            )

    def list_dataset_versions(
        self,
        dataset_id: str | None = None,
        *,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        if dataset_id:
            sql = """
                SELECT * FROM lineage_dataset_versions
                WHERE dataset_id = ?
                ORDER BY created_timestamp DESC, rowid DESC
                LIMIT ?
            """
            params: tuple[Any, ...] = (dataset_id, limit)
        else:
            sql = """
                SELECT * FROM lineage_dataset_versions
                ORDER BY created_timestamp DESC, rowid DESC
                LIMIT ?
            """
            params = (limit,)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    def get_latest_valid_version(self, dataset_id: str) -> dict[str, Any] | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                """
                SELECT * FROM lineage_dataset_versions
                WHERE dataset_id = ? AND version_status = ?
                ORDER BY created_timestamp DESC, rowid DESC
                LIMIT 1
                """,
                (dataset_id, VersionStatus.VALID.value),
            ).fetchone()
        return dict(row) if row is not None else None

    def get_version_at_or_before(
        self,
        dataset_id: str,
        timestamp_iso: str,
    ) -> dict[str, Any] | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                """
                SELECT * FROM lineage_dataset_versions
                WHERE dataset_id = ? AND created_timestamp <= ?
                ORDER BY created_timestamp DESC, rowid DESC
                LIMIT 1
                """,
                (dataset_id, timestamp_iso),
            ).fetchone()
        return dict(row) if row is not None else None

    # ------------------------------------------------------------------
    # EDGES & COLUMN MAPPINGS
    # ------------------------------------------------------------------
    def upsert_edge(self, edge: LineageEdgeRecord) -> None:
        with sqlite_connection(self.db_path) as conn:
            existing = conn.execute(
                """
                SELECT origin, first_seen_at FROM lineage_edges
                WHERE source_node_id = ? AND target_node_id = ? AND relationship_type = ?
                """,
                (edge.source_node_id, edge.target_node_id, edge.relationship_type),
            ).fetchone()
            merged_origin = _merge_origin(
                existing["origin"] if existing is not None else None,
                edge.origin.value,
            )
            first_seen = (
                existing["first_seen_at"] if existing is not None else edge.first_seen_at
            )
            conn.execute(
                """
                INSERT INTO lineage_edges (
                    edge_id, source_node_id, source_node_type, target_node_id,
                    target_node_type, pipeline_name, relationship_type,
                    origin, first_seen_at, last_seen_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_node_id, target_node_id, relationship_type) DO UPDATE SET
                    origin = excluded.origin,
                    last_seen_at = excluded.last_seen_at
                """,
                (
                    edge.edge_id,
                    edge.source_node_id,
                    edge.source_node_type,
                    edge.target_node_id,
                    edge.target_node_type,
                    edge.pipeline_name,
                    edge.relationship_type,
                    merged_origin,
                    first_seen,
                    edge.last_seen_at,
                ),
            )

    def list_edges(self) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM lineage_edges ORDER BY pipeline_name ASC, source_node_id ASC"
            ).fetchall()
        return [dict(r) for r in rows]

    def upsert_column_mapping(self, mapping: LineageColumnMappingRecord) -> None:
        with sqlite_connection(self.db_path) as conn:
            existing = conn.execute(
                """
                SELECT origin FROM lineage_column_mappings
                WHERE source_dataset = ? AND source_column = ?
                  AND target_dataset = ? AND target_column = ?
                  AND pipeline_name = ? AND transformation_type = ?
                """,
                (
                    mapping.source_dataset,
                    mapping.source_column,
                    mapping.target_dataset,
                    mapping.target_column,
                    mapping.pipeline_name,
                    mapping.transformation_type,
                ),
            ).fetchone()
            merged_origin = _merge_origin(
                existing["origin"] if existing is not None else None,
                mapping.origin.value,
            )
            conn.execute(
                """
                INSERT INTO lineage_column_mappings (
                    mapping_id, source_dataset, source_column, target_dataset,
                    target_column, transformation_type, transformation_expression,
                    pipeline_name, evidence_source, origin, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(
                    source_dataset, source_column, target_dataset,
                    target_column, pipeline_name, transformation_type
                ) DO UPDATE SET
                    transformation_expression = excluded.transformation_expression,
                    evidence_source = excluded.evidence_source,
                    origin = excluded.origin,
                    updated_at = excluded.updated_at
                """,
                (
                    mapping.mapping_id,
                    mapping.source_dataset,
                    mapping.source_column,
                    mapping.target_dataset,
                    mapping.target_column,
                    mapping.transformation_type,
                    mapping.transformation_expression,
                    mapping.pipeline_name,
                    mapping.evidence_source,
                    merged_origin,
                    mapping.updated_at,
                ),
            )

    def list_column_mappings(
        self,
        *,
        dataset_id: str | None = None,
        column_name: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if dataset_id:
            clauses.append("(source_dataset = ? OR target_dataset = ?)")
            params.extend([dataset_id, dataset_id])
        if column_name:
            clauses.append("(source_column = ? OR target_column = ?)")
            params.extend([column_name, column_name])

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"""
            SELECT * FROM lineage_column_mappings
            {where_sql}
            ORDER BY pipeline_name ASC, target_dataset ASC, target_column ASC
        """
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # IMPACT SNAPSHOTS & INCIDENT ASSOCIATIONS
    # ------------------------------------------------------------------
    def save_impact_snapshot(self, snapshot: LineageImpactSnapshot) -> None:
        sql = """
            INSERT INTO lineage_impact_snapshots (
                snapshot_id, root_asset_id, root_asset_type, root_run_id, incident_id,
                direct_downstream_datasets_count, transitive_downstream_datasets_count,
                affected_pipelines_count, affected_business_outputs_count,
                max_impact_depth, impact_summary_json, execution_provenance,
                business_data_provenance, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(snapshot_id) DO UPDATE SET
                direct_downstream_datasets_count = (
                    excluded.direct_downstream_datasets_count
                ),
                transitive_downstream_datasets_count = (
                    excluded.transitive_downstream_datasets_count
                ),
                affected_pipelines_count = excluded.affected_pipelines_count,
                affected_business_outputs_count = excluded.affected_business_outputs_count,
                max_impact_depth = excluded.max_impact_depth,
                impact_summary_json = excluded.impact_summary_json,
                created_at = excluded.created_at
        """
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                sql,
                (
                    snapshot.snapshot_id,
                    snapshot.root_asset_id,
                    snapshot.root_asset_type,
                    snapshot.root_run_id,
                    snapshot.incident_id,
                    len(snapshot.direct_downstream_datasets),
                    len(snapshot.transitive_downstream_datasets),
                    len(snapshot.affected_pipelines),
                    len(snapshot.affected_business_outputs),
                    snapshot.max_impact_depth,
                    snapshot.model_dump_json(),
                    snapshot.execution_provenance,
                    snapshot.business_data_provenance,
                    snapshot.created_at,
                ),
            )

    def save_incident_impacts(self, records: list[LineageIncidentImpactRecord]) -> None:
        if not records:
            return
        sql = """
            INSERT INTO lineage_incident_impacts (
                impact_record_id, snapshot_id, incident_id, root_pipeline_name,
                root_run_id, impacted_asset_id, impacted_asset_type,
                operational_status, dataset_validity, is_stale,
                preserved_valid_version_id, impact_classification, dependency_origin,
                impact_depth, dependency_path, dataset_version_id, explanation,
                execution_provenance, business_data_provenance, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(incident_id, impacted_asset_id, impacted_asset_type) DO UPDATE SET
                snapshot_id = excluded.snapshot_id,
                operational_status = excluded.operational_status,
                dataset_validity = excluded.dataset_validity,
                is_stale = excluded.is_stale,
                preserved_valid_version_id = COALESCE(
                    excluded.preserved_valid_version_id,
                    lineage_incident_impacts.preserved_valid_version_id
                ),
                impact_classification = excluded.impact_classification,
                dependency_origin = excluded.dependency_origin,
                impact_depth = excluded.impact_depth,
                dependency_path = excluded.dependency_path,
                dataset_version_id = COALESCE(
                    excluded.dataset_version_id, lineage_incident_impacts.dataset_version_id
                ),
                explanation = excluded.explanation,
                created_at = excluded.created_at
        """
        with sqlite_connection(self.db_path) as conn:
            for rec in records:
                conn.execute(
                    sql,
                    (
                        rec.impact_record_id,
                        rec.snapshot_id,
                        rec.incident_id,
                        rec.root_pipeline_name,
                        rec.root_run_id,
                        rec.impacted_asset_id,
                        rec.impacted_asset_type,
                        rec.operational_status.value,
                        rec.dataset_validity,
                        1 if rec.is_stale else 0,
                        rec.preserved_valid_version_id,
                        rec.impact_classification.value,
                        rec.dependency_origin,
                        rec.impact_depth,
                        rec.dependency_path,
                        rec.dataset_version_id,
                        rec.explanation,
                        rec.execution_provenance,
                        rec.business_data_provenance,
                        rec.created_at,
                    ),
                )

    def list_impact_snapshots(self, limit: int = 50) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                """
                SELECT * FROM lineage_impact_snapshots
                ORDER BY created_at DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        results: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["impact_summary"] = json.loads(item["impact_summary_json"] or "{}")
            results.append(item)
        return results

    def list_incident_impacts(
        self,
        incident_id: str | None = None,
        *,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        if incident_id:
            sql = """
                SELECT * FROM lineage_incident_impacts
                WHERE incident_id = ?
                ORDER BY impact_depth ASC, impacted_asset_id ASC
                LIMIT ?
            """
            params: tuple[Any, ...] = (incident_id, limit)
        else:
            sql = """
                SELECT * FROM lineage_incident_impacts
                ORDER BY created_at DESC, impact_depth ASC
                LIMIT ?
            """
            params = (limit,)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]
