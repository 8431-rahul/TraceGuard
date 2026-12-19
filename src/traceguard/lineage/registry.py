"""Lightweight dataset discovery, schema inspection, and canonical registration."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.models import (
    EdgeOrigin,
    LineageDatasetRecord,
    LineageEdgeRecord,
)
from traceguard.metadata.lineage_repository import LineageMetadataRepository


def utc_now_iso() -> str:
    """Return current UTC ISO-8601 timestamp."""
    return datetime.now(UTC).isoformat()


def normalize_canonical_path(path: Path, project_root: Path) -> str:
    """Convert a filesystem path into a portable project-relative POSIX string where possible."""
    resolved = path.resolve()
    root_resolved = project_root.resolve()
    try:
        return resolved.relative_to(root_resolved).as_posix()
    except ValueError:
        return resolved.as_posix()


def compute_schema_fingerprint_from_types(column_types: dict[str, str]) -> str:
    """Compute a deterministic SHA-256 fingerprint from column names and type strings."""
    if not column_types:
        return hashlib.sha256(b"").hexdigest()[:16]
    parts = [f"{col}:{column_types[col]}" for col in sorted(column_types)]
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:16]


def compute_file_fingerprint(path: Path, *, chunk_size: int = 65536) -> str | None:
    """Compute a chunked SHA-256 content digest without loading large files into memory."""
    if not path.is_file():
        return None
    hasher = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(chunk_size)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()[:16]


@dataclass(frozen=True)
class FileSchemaMetadata:
    """Lightweight inspected metadata for a Parquet or CSV dataset on disk."""

    exists: bool
    file_format: str
    columns: list[str]
    column_types: dict[str, str]
    schema_fingerprint: str | None
    row_count: int | None
    content_fingerprint: str | None


def inspect_dataset_file(path: Path, *, sample_csv_rows: int = 100) -> FileSchemaMetadata:
    """Inspect dataset schema and row counts using metadata/sampling without full file reads."""
    if not path.is_file():
        fmt = path.suffix.lstrip(".").lower() or "unknown"
        if fmt not in {"csv", "parquet", "json"}:
            fmt = "unknown"
        return FileSchemaMetadata(
            exists=False,
            file_format=fmt,
            columns=[],
            column_types={},
            schema_fingerprint=None,
            row_count=None,
            content_fingerprint=None,
        )

    suffix = path.suffix.lower()
    if suffix == ".parquet":
        pf = pq.ParquetFile(path)
        arrow_schema = pf.schema_arrow
        columns = [str(f.name) for f in arrow_schema]
        col_types = {str(f.name): str(f.type) for f in arrow_schema}
        row_count = int(pf.metadata.num_rows) if pf.metadata is not None else None
        return FileSchemaMetadata(
            exists=True,
            file_format="parquet",
            columns=columns,
            column_types=col_types,
            schema_fingerprint=compute_schema_fingerprint_from_types(col_types),
            row_count=row_count,
            content_fingerprint=compute_file_fingerprint(path),
        )

    if suffix == ".csv":
        sample_df = pd.read_csv(path, nrows=sample_csv_rows)
        columns = [str(c) for c in sample_df.columns]
        col_types = {str(c): str(sample_df[c].dtype) for c in sample_df.columns}
        with path.open("rb") as fh:
            line_count = sum(1 for _ in fh)
        row_count = max(line_count - 1, 0)
        return FileSchemaMetadata(
            exists=True,
            file_format="csv",
            columns=columns,
            column_types=col_types,
            schema_fingerprint=compute_schema_fingerprint_from_types(col_types),
            row_count=row_count,
            content_fingerprint=compute_file_fingerprint(path),
        )

    return FileSchemaMetadata(
        exists=True,
        file_format="json" if suffix == ".json" else "unknown",
        columns=[],
        column_types={},
        schema_fingerprint=None,
        row_count=None,
        content_fingerprint=compute_file_fingerprint(path),
    )


def _edge_id(source_node: str, target_node: str, rel_type: str) -> str:
    digest = hashlib.sha256(f"{source_node}|{target_node}|{rel_type}".encode()).hexdigest()[:12]
    return f"edge-{digest}"


@dataclass(frozen=True)
class DiscoveryResult:
    """Summary returned by dataset discovery and static lineage sync."""

    registered_datasets: int
    updated_datasets: int
    schema_changes: list[dict[str, Any]] = field(default_factory=list)
    declared_edges_synced: int = 0


class DatasetRegistry:
    """Discovers, inspects, and registers datasets into SQLite without duplicates."""

    def __init__(self, config: TraceGuardConfig, repo: LineageMetadataRepository) -> None:
        self.config = config
        self.repo = repo

    def _declared_by_path(self) -> dict[str, tuple[str, Any]]:
        mapping: dict[str, tuple[str, Any]] = {}
        for dataset_id, ddef in self.config.lineage_config.datasets.items():
            resolved = (self.config.project_root / ddef.path).resolve()
            canonical = normalize_canonical_path(resolved, self.config.project_root)
            mapping[canonical] = (dataset_id, ddef)
        return mapping

    def _infer_pipeline_declared_entries(self) -> list[dict[str, Any]]:
        storage = self.config.storage
        inferred: list[dict[str, Any]] = []
        for pname, pcfg in self.config.pipelines_config.pipelines.items():
            if pcfg.source_file:
                inferred.append(
                    {
                        "dataset_id": f"raw.{pcfg.dataset_name}",
                        "dataset_name": pcfg.dataset_name,
                        "path": storage.raw_dir / pcfg.source_file,
                        "layer": "RAW",
                        "format": "csv",
                        "business_output": False,
                    }
                )
            if pcfg.bronze_file:
                inferred.append(
                    {
                        "dataset_id": f"bronze.{pcfg.dataset_name}",
                        "dataset_name": pcfg.dataset_name,
                        "path": storage.bronze_dir / pcfg.bronze_file,
                        "layer": "BRONZE",
                        "format": "parquet",
                        "business_output": False,
                    }
                )
            if pcfg.silver_file:
                inferred.append(
                    {
                        "dataset_id": f"silver.{pcfg.dataset_name}",
                        "dataset_name": pcfg.dataset_name,
                        "path": storage.silver_dir / pcfg.silver_file,
                        "layer": "SILVER",
                        "format": "parquet",
                        "business_output": False,
                    }
                )
            if pcfg.quarantine_file:
                inferred.append(
                    {
                        "dataset_id": f"quarantine.{pcfg.dataset_name}",
                        "dataset_name": Path(pcfg.quarantine_file).stem,
                        "path": storage.quarantine_dir / pcfg.quarantine_file,
                        "layer": "QUARANTINE",
                        "format": "parquet",
                        "business_output": False,
                    }
                )
            if pcfg.gold_file:
                inferred.append(
                    {
                        "dataset_id": f"gold.{pcfg.dataset_name}",
                        "dataset_name": pcfg.dataset_name,
                        "path": storage.gold_dir / pcfg.gold_file,
                        "layer": "GOLD",
                        "format": "parquet",
                        "business_output": True,
                    }
                )
            _ = pname
        return inferred

    def register_dataset_path(
        self,
        path: Path,
        *,
        storage_layer: str,
        dataset_id: str | None = None,
        dataset_name: str | None = None,
        business_output: bool = False,
        is_declared: bool = False,
        schema_changes_out: list[dict[str, Any]] | None = None,
    ) -> tuple[LineageDatasetRecord, bool]:
        """Register or refresh a single dataset file using canonical path deduplication."""
        canonical = normalize_canonical_path(path, self.config.project_root)
        existing_by_path = self.repo.get_dataset_by_path(canonical)
        declared_map = self._declared_by_path()
        if canonical in declared_map:
            decl_id, decl_def = declared_map[canonical]
            dataset_id = decl_id
            dataset_name = decl_def.dataset_name
            storage_layer = decl_def.storage_layer.value
            business_output = decl_def.business_output
            is_declared = True

        resolved_id = (
            existing_by_path["dataset_id"]
            if existing_by_path is not None
            else (dataset_id or f"{storage_layer.lower()}.{path.stem}")
        )
        existing = existing_by_path or self.repo.get_dataset(resolved_id)
        now = utc_now_iso()
        meta = inspect_dataset_file(path)

        if (
            existing is not None
            and meta.schema_fingerprint is not None
            and existing.get("schema_fingerprint")
            and existing["schema_fingerprint"] != meta.schema_fingerprint
            and schema_changes_out is not None
        ):
            schema_changes_out.append(
                {
                    "dataset_id": resolved_id,
                    "previous_fingerprint": existing["schema_fingerprint"],
                    "new_fingerprint": meta.schema_fingerprint,
                    "previous_columns": existing.get("detected_columns", []),
                    "new_columns": meta.columns,
                    "detected_at": now,
                }
            )

        prov_biz = self.config.anomaly_config.provenance.business_data_provenance.value
        record = LineageDatasetRecord(
            dataset_id=resolved_id,
            dataset_name=dataset_name or path.stem,
            canonical_path=canonical,
            storage_layer=storage_layer.upper(),
            file_format=meta.file_format,
            schema_fingerprint=meta.schema_fingerprint,
            detected_columns=meta.columns,
            column_types=meta.column_types,
            row_count=meta.row_count,
            business_output=business_output,
            business_data_provenance=prov_biz,
            is_declared=is_declared,
            registration_timestamp=(
                existing["registration_timestamp"] if existing is not None else now
            ),
            last_updated_timestamp=now,
        )
        self.repo.upsert_dataset(record)
        return record, (existing is None)

    def sync_static_edges(self) -> int:
        """Synchronize declared Dataset -> Pipeline -> Dataset edges from lineage config."""
        now = utc_now_iso()
        count = 0
        for pname, pdef in self.config.lineage_config.pipelines.items():
            pipe_node = f"pipeline:{pname}"
            for ds_in in pdef.inputs:
                ds_node = f"dataset:{ds_in}"
                self.repo.upsert_edge(
                    LineageEdgeRecord(
                        edge_id=_edge_id(ds_node, pipe_node, "CONSUMES"),
                        source_node_id=ds_node,
                        source_node_type="DATASET",
                        target_node_id=pipe_node,
                        target_node_type="PIPELINE",
                        pipeline_name=pname,
                        relationship_type="CONSUMES",
                        origin=EdgeOrigin.DECLARED,
                        first_seen_at=now,
                        last_seen_at=now,
                    )
                )
                count += 1
            for ds_out in pdef.outputs:
                ds_node = f"dataset:{ds_out}"
                self.repo.upsert_edge(
                    LineageEdgeRecord(
                        edge_id=_edge_id(pipe_node, ds_node, "PRODUCES"),
                        source_node_id=pipe_node,
                        source_node_type="PIPELINE",
                        target_node_id=ds_node,
                        target_node_type="DATASET",
                        pipeline_name=pname,
                        relationship_type="PRODUCES",
                        origin=EdgeOrigin.DECLARED,
                        first_seen_at=now,
                        last_seen_at=now,
                    )
                )
                count += 1
            for ds_quar in pdef.quarantine_outputs:
                ds_node = f"dataset:{ds_quar}"
                self.repo.upsert_edge(
                    LineageEdgeRecord(
                        edge_id=_edge_id(pipe_node, ds_node, "QUARANTINES"),
                        source_node_id=pipe_node,
                        source_node_type="PIPELINE",
                        target_node_id=ds_node,
                        target_node_type="DATASET",
                        pipeline_name=pname,
                        relationship_type="QUARANTINES",
                        origin=EdgeOrigin.DECLARED,
                        first_seen_at=now,
                        last_seen_at=now,
                    )
                )
                count += 1
        return count

    def discover_and_register_all(self, *, include_staging: bool = False) -> DiscoveryResult:
        """Scan storage layers and declared configs to register datasets cleanly."""
        registered = 0
        updated = 0
        changes: list[dict[str, Any]] = []
        seen_paths: set[str] = set()

        def _process(
            path: Path,
            layer: str,
            *,
            ds_id: str | None = None,
            ds_name: str | None = None,
            business_output: bool = False,
            is_declared: bool = False,
        ) -> None:
            nonlocal registered, updated
            canonical = normalize_canonical_path(path, self.config.project_root)
            if canonical in seen_paths:
                return
            seen_paths.add(canonical)
            _, is_new = self.register_dataset_path(
                path,
                storage_layer=layer,
                dataset_id=ds_id,
                dataset_name=ds_name,
                business_output=business_output,
                is_declared=is_declared,
                schema_changes_out=changes,
            )
            if is_new:
                registered += 1
            else:
                updated += 1

        # 1. Explicit declarations in config/lineage.yaml
        for ds_id, ddef in self.config.lineage_config.datasets.items():
            _process(
                self.config.project_root / ddef.path,
                ddef.storage_layer.value,
                ds_id=ds_id,
                ds_name=ddef.dataset_name,
                business_output=ddef.business_output,
                is_declared=True,
            )

        # 2. Declared pipeline inputs/outputs from config/pipelines.yaml
        for entry in self._infer_pipeline_declared_entries():
            _process(
                entry["path"],
                entry["layer"],
                ds_id=entry["dataset_id"],
                ds_name=entry["dataset_name"],
                business_output=entry["business_output"],
                is_declared=True,
            )

        # 3. Filesystem scan across Raw, Bronze, Silver, Quarantine, Gold (and optionally Staging)
        layer_dirs: list[tuple[str, Path]] = [
            ("RAW", self.config.storage.raw_dir),
            ("BRONZE", self.config.storage.bronze_dir),
            ("SILVER", self.config.storage.silver_dir),
            ("QUARANTINE", self.config.storage.quarantine_dir),
            ("GOLD", self.config.storage.gold_dir),
        ]
        if include_staging:
            layer_dirs.append(("STAGING", self.config.storage.staging_dir))

        for layer_name, dir_path in layer_dirs:
            if not dir_path.is_dir():
                continue
            for file_path in sorted(dir_path.iterdir()):
                if not file_path.is_file():
                    continue
                if file_path.suffix.lower() not in {".csv", ".parquet"}:
                    continue
                _process(
                    file_path,
                    layer_name,
                    business_output=(layer_name == "GOLD"),
                )

        edges_synced = self.sync_static_edges()
        return DiscoveryResult(
            registered_datasets=registered,
            updated_datasets=updated,
            schema_changes=changes,
            declared_edges_synced=edges_synced,
        )
