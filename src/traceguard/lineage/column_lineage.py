"""Column-level lineage synchronization, runtime mapping, and multi-hop traversal."""

from __future__ import annotations

import hashlib
from collections import deque
from datetime import UTC, datetime
from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.models import EdgeOrigin, LineageColumnMappingRecord
from traceguard.metadata.lineage_repository import LineageMetadataRepository


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _mapping_id(
    source_ds: str,
    source_col: str,
    target_ds: str,
    target_col: str,
    pipeline_name: str,
    tx_type: str,
) -> str:
    raw = f"{source_ds}.{source_col}->{target_ds}.{target_col}|{pipeline_name}|{tx_type}"
    return f"cmap-{hashlib.sha256(raw.encode()).hexdigest()[:12]}"


class ColumnLineageService:
    """Manages declared + runtime-observed column mappings and multi-hop tracing."""

    def __init__(self, config: TraceGuardConfig, repo: LineageMetadataRepository) -> None:
        self.config = config
        self.repo = repo

    def sync_declared_mappings(self) -> int:
        """Persist declared code-backed column mappings from ``config/lineage.yaml``."""
        now = _utc_now()
        count = 0
        for item in self.config.lineage_config.column_mappings:
            tx_type = item.transformation_type.value
            rec = LineageColumnMappingRecord(
                mapping_id=_mapping_id(
                    item.source_dataset,
                    item.source_column,
                    item.target_dataset,
                    item.target_column,
                    item.pipeline_name,
                    tx_type,
                ),
                source_dataset=item.source_dataset,
                source_column=item.source_column,
                target_dataset=item.target_dataset,
                target_column=item.target_column,
                transformation_type=tx_type,
                transformation_expression=item.transformation_expression,
                pipeline_name=item.pipeline_name,
                evidence_source=item.evidence_source,
                origin=EdgeOrigin.DECLARED,
                updated_at=now,
            )
            self.repo.upsert_column_mapping(rec)
            count += 1
        return count

    def record_runtime_column_observations(
        self,
        *,
        pipeline_name: str,
        input_columns_by_dataset: dict[str, list[str]],
        output_columns_by_dataset: dict[str, list[str]],
    ) -> int:
        """Promote declared mappings observed in runtime schemas and capture unmapped columns.

        Only records mappings backed by declared expressions or direct runtime matching; any
        unexplained extra column defaults to ``UNKNOWN`` rather than guessing transformations.
        """
        now = _utc_now()
        declared = [
            m
            for m in self.config.lineage_config.column_mappings
            if m.pipeline_name == pipeline_name
        ]
        observed_count = 0

        # Track which target columns have declared code-backed evidence
        explained_targets: set[tuple[str, str]] = set()
        for m in declared:
            src_cols = set(input_columns_by_dataset.get(m.source_dataset, []))
            tgt_cols = set(output_columns_by_dataset.get(m.target_dataset, []))
            if not src_cols or not tgt_cols:
                continue
            if m.source_column in src_cols and m.target_column in tgt_cols:
                explained_targets.add((m.target_dataset, m.target_column))
                self.repo.upsert_column_mapping(
                    LineageColumnMappingRecord(
                        mapping_id=_mapping_id(
                            m.source_dataset,
                            m.source_column,
                            m.target_dataset,
                            m.target_column,
                            pipeline_name,
                            m.transformation_type.value,
                        ),
                        source_dataset=m.source_dataset,
                        source_column=m.source_column,
                        target_dataset=m.target_dataset,
                        target_column=m.target_column,
                        transformation_type=m.transformation_type.value,
                        transformation_expression=m.transformation_expression,
                        pipeline_name=pipeline_name,
                        evidence_source=m.evidence_source,
                        origin=EdgeOrigin.OBSERVED,
                        updated_at=now,
                    )
                )
                observed_count += 1

        # Observe any quarantine/extra target columns without inventing transformations
        for target_ds, tgt_cols in output_columns_by_dataset.items():
            for tgt_col in tgt_cols:
                if (target_ds, tgt_col) in explained_targets:
                    continue
                if target_ds.startswith("quarantine."):
                    if tgt_col == "_quarantine_reason":
                        for src_ds in input_columns_by_dataset:
                            self.repo.upsert_column_mapping(
                                LineageColumnMappingRecord(
                                    mapping_id=_mapping_id(
                                        src_ds,
                                        "*",
                                        target_ds,
                                        tgt_col,
                                        pipeline_name,
                                        "DERIVED",
                                    ),
                                    source_dataset=src_ds,
                                    source_column="*",
                                    target_dataset=target_ds,
                                    target_column=tgt_col,
                                    transformation_type="DERIVED",
                                    transformation_expression=(
                                        "';'.join(null/type/range/duplicate violations)"
                                    ),
                                    pipeline_name=pipeline_name,
                                    evidence_source="quality/engine.py:603",
                                    origin=EdgeOrigin.OBSERVED,
                                    updated_at=now,
                                )
                            )
                            observed_count += 1
                    else:
                        for src_ds, src_cols in input_columns_by_dataset.items():
                            if tgt_col in src_cols:
                                self.repo.upsert_column_mapping(
                                    LineageColumnMappingRecord(
                                        mapping_id=_mapping_id(
                                            src_ds,
                                            tgt_col,
                                            target_ds,
                                            tgt_col,
                                            pipeline_name,
                                            "DIRECT_COPY",
                                        ),
                                        source_dataset=src_ds,
                                        source_column=tgt_col,
                                        target_dataset=target_ds,
                                        target_column=tgt_col,
                                        transformation_type="DIRECT_COPY",
                                        transformation_expression=(
                                            f"quarantine_df['{tgt_col}'] (invalid row subset)"
                                        ),
                                        pipeline_name=pipeline_name,
                                        evidence_source="quality/engine.py:601",
                                        origin=EdgeOrigin.OBSERVED,
                                        updated_at=now,
                                    )
                                )
                                observed_count += 1
                else:
                    # Unexpected target column (e.g. schema drift in Bronze): record UNKNOWN
                    for src_ds, src_cols in input_columns_by_dataset.items():
                        src_col = tgt_col if tgt_col in src_cols else "<unknown>"
                        tx_type = "DIRECT_COPY" if tgt_col in src_cols else "UNKNOWN"
                        self.repo.upsert_column_mapping(
                            LineageColumnMappingRecord(
                                mapping_id=_mapping_id(
                                    src_ds,
                                    src_col,
                                    target_ds,
                                    tgt_col,
                                    pipeline_name,
                                    tx_type,
                                ),
                                source_dataset=src_ds,
                                source_column=src_col,
                                target_dataset=target_ds,
                                target_column=tgt_col,
                                transformation_type=tx_type,
                                transformation_expression=(
                                    "Runtime observed column without declared transform rule"
                                ),
                                pipeline_name=pipeline_name,
                                evidence_source="runtime_schema_inspection",
                                origin=EdgeOrigin.OBSERVED,
                                updated_at=now,
                            )
                        )
                        observed_count += 1
        return observed_count

    def trace_column_lineage(
        self,
        *,
        dataset_id: str | None = None,
        column_name: str,
        direction: str = "both",
    ) -> dict[str, list[dict[str, Any]]]:
        """Traverse upstream and/or downstream column-level transformation mappings."""
        all_mappings = self.repo.list_column_mappings()
        forward: dict[tuple[str, str], list[dict[str, Any]]] = {}
        reverse: dict[tuple[str, str], list[dict[str, Any]]] = {}
        start_nodes: set[tuple[str, str]] = set()

        for m in all_mappings:
            src_key = (str(m["source_dataset"]), str(m["source_column"]))
            tgt_key = (str(m["target_dataset"]), str(m["target_column"]))
            forward.setdefault(src_key, []).append(m)
            reverse.setdefault(tgt_key, []).append(m)
            if dataset_id:
                if src_key == (dataset_id, column_name):
                    start_nodes.add(src_key)
                if tgt_key == (dataset_id, column_name):
                    start_nodes.add(tgt_key)
            else:
                if m["source_column"] == column_name:
                    start_nodes.add(src_key)
                if m["target_column"] == column_name:
                    start_nodes.add(tgt_key)

        upstream_edges: list[dict[str, Any]] = []
        downstream_edges: list[dict[str, Any]] = []

        if direction in {"upstream", "both"}:
            visited: set[tuple[str, str]] = set(start_nodes)
            queue: deque[tuple[str, str]] = deque(sorted(start_nodes))
            seen_ids: set[str] = set()
            while queue:
                cur = queue.popleft()
                for m in reverse.get(cur, []):
                    if m["mapping_id"] not in seen_ids:
                        seen_ids.add(m["mapping_id"])
                        upstream_edges.append(m)
                    nxt = (str(m["source_dataset"]), str(m["source_column"]))
                    if nxt not in visited:
                        visited.add(nxt)
                        queue.append(nxt)

        if direction in {"downstream", "both"}:
            visited = set(start_nodes)
            queue = deque(sorted(start_nodes))
            seen_ids = set()
            while queue:
                cur = queue.popleft()
                for m in forward.get(cur, []):
                    if m["mapping_id"] not in seen_ids:
                        seen_ids.add(m["mapping_id"])
                        downstream_edges.append(m)
                    nxt = (str(m["target_dataset"]), str(m["target_column"]))
                    if nxt not in visited:
                        visited.add(nxt)
                        queue.append(nxt)

        return {
            "upstream_mappings": upstream_edges,
            "downstream_mappings": downstream_edges,
        }
