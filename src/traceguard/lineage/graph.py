"""Lightweight pure-Python graph engine for dataset, pipeline, and column lineage."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any

from traceguard.metadata.lineage_repository import LineageMetadataRepository


def normalize_node_id(identifier: str, *, default_kind: str = "DATASET") -> str:
    """Normalize raw dataset/pipeline identifiers to ``dataset:<id>`` or ``pipeline:<name>``."""
    cleaned = identifier.strip()
    if cleaned.startswith(("dataset:", "pipeline:")):
        return cleaned
    prefix = "pipeline:" if default_kind.upper() == "PIPELINE" else "dataset:"
    return f"{prefix}{cleaned}"


def strip_node_prefix(node_id: str) -> str:
    """Return bare dataset ID or pipeline name without ``dataset:``/``pipeline:`` prefix."""
    if ":" in node_id and node_id.split(":", 1)[0] in {"dataset", "pipeline"}:
        return node_id.split(":", 1)[1]
    return node_id


@dataclass(frozen=True)
class GraphNode:
    """Vertex in the TraceGuard lineage graph."""

    node_id: str
    node_type: str  # 'DATASET' | 'PIPELINE'
    label: str
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class GraphEdge:
    """Directed edge in the TraceGuard lineage graph."""

    edge_id: str
    source_node_id: str
    target_node_id: str
    pipeline_name: str
    relationship_type: str
    origin: str  # DECLARED | OBSERVED | DECLARED_AND_OBSERVED


@dataclass(frozen=True)
class CycleDiagnostic:
    """Cycle finding with human-readable explanation."""

    cycle_nodes: list[str]
    message: str


class LineageGraph:
    """Directed lineage graph supporting upstream, downstream, path, and cycle analysis."""

    def __init__(
        self,
        nodes: dict[str, GraphNode] | None = None,
        edges: list[GraphEdge] | None = None,
        column_mappings: list[dict[str, Any]] | None = None,
    ) -> None:
        self.nodes: dict[str, GraphNode] = dict(nodes or {})
        self.edges: list[GraphEdge] = list(edges or [])
        self.column_mappings: list[dict[str, Any]] = list(column_mappings or [])

        self._forward: dict[str, list[GraphEdge]] = {}
        self._reverse: dict[str, list[GraphEdge]] = {}
        for edge in self.edges:
            if edge.source_node_id not in self.nodes:
                ntype = "PIPELINE" if edge.source_node_id.startswith("pipeline:") else "DATASET"
                self.nodes[edge.source_node_id] = GraphNode(
                    node_id=edge.source_node_id,
                    node_type=ntype,
                    label=strip_node_prefix(edge.source_node_id),
                )
            if edge.target_node_id not in self.nodes:
                ntype = "PIPELINE" if edge.target_node_id.startswith("pipeline:") else "DATASET"
                self.nodes[edge.target_node_id] = GraphNode(
                    node_id=edge.target_node_id,
                    node_type=ntype,
                    label=strip_node_prefix(edge.target_node_id),
                )
            self._forward.setdefault(edge.source_node_id, []).append(edge)
            self._reverse.setdefault(edge.target_node_id, []).append(edge)

        for nid in self._forward:
            self._forward[nid].sort(key=lambda e: (e.target_node_id, e.relationship_type))
        for nid in self._reverse:
            self._reverse[nid].sort(key=lambda e: (e.source_node_id, e.relationship_type))

    @classmethod
    def from_repository(cls, repo: LineageMetadataRepository) -> LineageGraph:
        """Load dataset nodes, edges, and column mappings from SQLite."""
        nodes: dict[str, GraphNode] = {}
        for ds in repo.list_datasets():
            nid = f"dataset:{ds['dataset_id']}"
            nodes[nid] = GraphNode(
                node_id=nid,
                node_type="DATASET",
                label=str(ds["dataset_id"]),
                metadata=ds,
            )

        edges: list[GraphEdge] = []
        for row in repo.list_edges():
            pnode = f"pipeline:{row['pipeline_name']}"
            if pnode not in nodes:
                nodes[pnode] = GraphNode(
                    node_id=pnode,
                    node_type="PIPELINE",
                    label=str(row["pipeline_name"]),
                    metadata={"pipeline_name": row["pipeline_name"]},
                )
            edges.append(
                GraphEdge(
                    edge_id=str(row["edge_id"]),
                    source_node_id=str(row["source_node_id"]),
                    target_node_id=str(row["target_node_id"]),
                    pipeline_name=str(row["pipeline_name"]),
                    relationship_type=str(row["relationship_type"]),
                    origin=str(row["origin"]),
                )
            )
        return cls(nodes=nodes, edges=edges, column_mappings=repo.list_column_mappings())

    def resolve_node(self, identifier: str) -> str | None:
        """Resolve bare or prefixed dataset/pipeline identifier to an existing graph node."""
        if identifier in self.nodes:
            return identifier
        ds_cand = normalize_node_id(identifier, default_kind="DATASET")
        if ds_cand in self.nodes:
            return ds_cand
        pipe_cand = normalize_node_id(identifier, default_kind="PIPELINE")
        if pipe_cand in self.nodes:
            return pipe_cand
        return None

    def direct_parents(self, identifier: str) -> list[GraphEdge]:
        """Return incoming edges immediately targeting ``identifier``."""
        nid = self.resolve_node(identifier)
        return list(self._reverse.get(nid, [])) if nid else []

    def direct_children(self, identifier: str) -> list[GraphEdge]:
        """Return outgoing edges immediately leaving ``identifier``."""
        nid = self.resolve_node(identifier)
        return list(self._forward.get(nid, [])) if nid else []

    def _traverse(
        self,
        identifier: str,
        adjacency: dict[str, list[GraphEdge]],
        *,
        reverse: bool,
    ) -> list[dict[str, Any]]:
        start = self.resolve_node(identifier)
        if not start:
            return []

        visited: set[str] = {start}
        queue: deque[tuple[str, int, list[str], str]] = deque([(start, 0, [start], "")])
        findings: list[dict[str, Any]] = []

        while queue:
            cur, depth, path, via_origin = queue.popleft()
            for edge in adjacency.get(cur, []):
                nxt = edge.source_node_id if reverse else edge.target_node_id
                if nxt in visited:
                    continue
                visited.add(nxt)
                nxt_depth = depth + 1
                nxt_path = [nxt, *path] if reverse else [*path, nxt]
                origin_label = (
                    edge.origin
                    if not via_origin or via_origin == edge.origin
                    else "MIXED"
                )
                node = self.nodes.get(nxt)
                findings.append(
                    {
                        "node_id": nxt,
                        "label": node.label if node else strip_node_prefix(nxt),
                        "node_type": node.node_type if node else (
                            "PIPELINE" if nxt.startswith("pipeline:") else "DATASET"
                        ),
                        "depth": nxt_depth,
                        "dataset_hop_depth": (nxt_depth + 1) // 2
                        if nxt.startswith("dataset:")
                        else (nxt_depth + 1) // 2,
                        "relationship_type": edge.relationship_type,
                        "edge_origin": edge.origin,
                        "path_origin": origin_label,
                        "path": [strip_node_prefix(p) for p in nxt_path],
                        "metadata": node.metadata if node else {},
                    }
                )
                queue.append((nxt, nxt_depth, nxt_path, origin_label))
        return findings

    def upstream(self, identifier: str) -> list[dict[str, Any]]:
        """Return all transitive upstream datasets and pipelines contributing to ``identifier``."""
        return self._traverse(identifier, self._reverse, reverse=True)

    def downstream(self, identifier: str) -> list[dict[str, Any]]:
        """Return all transitive downstream pipelines and datasets depending on ``identifier``."""
        return self._traverse(identifier, self._forward, reverse=False)

    def upstream_datasets(self, identifier: str) -> list[dict[str, Any]]:
        return [item for item in self.upstream(identifier) if item["node_type"] == "DATASET"]

    def downstream_datasets(self, identifier: str) -> list[dict[str, Any]]:
        return [item for item in self.downstream(identifier) if item["node_type"] == "DATASET"]

    def find_paths(
        self,
        source_identifier: str,
        target_identifier: str,
        *,
        max_paths: int = 20,
    ) -> list[dict[str, Any]]:
        """Trace acyclic directed paths between two connected nodes."""
        start = self.resolve_node(source_identifier)
        end = self.resolve_node(target_identifier)
        if not start or not end:
            return []

        results: list[dict[str, Any]] = []

        def _dfs(cur: str, node_path: list[str], edge_origins: list[str]) -> None:
            if len(results) >= max_paths:
                return
            if cur == end and len(node_path) > 1:
                labels = [
                    (
                        f"[{strip_node_prefix(n)}]"
                        if n.startswith("pipeline:")
                        else strip_node_prefix(n)
                    )
                    for n in node_path
                ]
                results.append(
                    {
                        "nodes": list(node_path),
                        "formatted_path": " -> ".join(labels),
                        "origins": list(edge_origins),
                        "hop_count": len(edge_origins),
                    }
                )
                return
            for edge in self._forward.get(cur, []):
                if edge.target_node_id in node_path:
                    continue
                _dfs(
                    edge.target_node_id,
                    [*node_path, edge.target_node_id],
                    [*edge_origins, edge.origin],
                )

        _dfs(start, [start], [])
        return results

    def detect_cycles(self) -> list[CycleDiagnostic]:
        """Detect circular dependencies across datasets and pipelines."""
        state: dict[str, int] = {}  # 0=unvisited, 1=visiting, 2=visited
        stack: list[str] = []
        cycles: list[CycleDiagnostic] = []
        seen_signatures: set[tuple[str, ...]] = set()

        def _dfs(node_id: str) -> None:
            state[node_id] = 1
            stack.append(node_id)
            for edge in self._forward.get(node_id, []):
                nxt = edge.target_node_id
                nxt_state = state.get(nxt, 0)
                if nxt_state == 1:
                    idx = stack.index(nxt)
                    cycle = [*stack[idx:], nxt]
                    sig = tuple(sorted(cycle[:-1]))
                    if sig not in seen_signatures:
                        seen_signatures.add(sig)
                        readable = " -> ".join(strip_node_prefix(n) for n in cycle)
                        cycles.append(
                            CycleDiagnostic(
                                cycle_nodes=cycle,
                                message=f"Cyclic lineage dependency detected: {readable}",
                            )
                        )
                elif nxt_state == 0:
                    _dfs(nxt)
            stack.pop()
            state[node_id] = 2

        for nid in sorted(self.nodes):
            if state.get(nid, 0) == 0:
                _dfs(nid)
        return cycles

    def isolated_datasets(self) -> list[GraphNode]:
        """Return registered dataset nodes with zero incoming or outgoing edges."""
        isolated: list[GraphNode] = []
        for nid in sorted(self.nodes):
            node = self.nodes[nid]
            if node.node_type != "DATASET":
                continue
            if not self._forward.get(nid) and not self._reverse.get(nid):
                isolated.append(node)
        return isolated

    def subgraph(
        self,
        center_identifier: str | None = None,
        *,
        mode: str = "full",
    ) -> dict[str, Any]:
        """Return compact node/edge dictionaries suitable for CLI export or Plotly rendering."""
        if not center_identifier:
            kept_ids = set(self.nodes.keys())
        else:
            center = self.resolve_node(center_identifier)
            if not center:
                return {"nodes": [], "edges": []}
            kept_ids = {center}
            if mode in {"upstream", "full"}:
                kept_ids.update(item["node_id"] for item in self.upstream(center))
            if mode in {"downstream", "full"}:
                kept_ids.update(item["node_id"] for item in self.downstream(center))

        sub_nodes = [
            {
                "node_id": nid,
                "node_type": self.nodes[nid].node_type,
                "label": self.nodes[nid].label,
                "metadata": self.nodes[nid].metadata,
            }
            for nid in sorted(kept_ids)
            if nid in self.nodes
        ]
        sub_edges = [
            {
                "edge_id": e.edge_id,
                "source_node_id": e.source_node_id,
                "target_node_id": e.target_node_id,
                "pipeline_name": e.pipeline_name,
                "relationship_type": e.relationship_type,
                "origin": e.origin,
            }
            for e in self.edges
            if e.source_node_id in kept_ids and e.target_node_id in kept_ids
        ]
        return {"nodes": sub_nodes, "edges": sub_edges}

    def export_dict(self) -> dict[str, Any]:
        """Serialize the complete lineage graph, isolated datasets, and cycle diagnostics."""
        cycles = [
            {"cycle_nodes": c.cycle_nodes, "message": c.message}
            for c in self.detect_cycles()
        ]
        return {
            "summary": {
                "dataset_nodes": sum(
                    1 for n in self.nodes.values() if n.node_type == "DATASET"
                ),
                "pipeline_nodes": sum(
                    1 for n in self.nodes.values() if n.node_type == "PIPELINE"
                ),
                "edges": len(self.edges),
                "column_mappings": len(self.column_mappings),
                "isolated_datasets": [n.label for n in self.isolated_datasets()],
                "cycles_detected": len(cycles),
            },
            **self.subgraph(None, mode="full"),
            "column_mappings": self.column_mappings,
            "cycles": cycles,
        }
