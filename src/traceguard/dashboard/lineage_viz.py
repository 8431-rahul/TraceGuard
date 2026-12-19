"""Plotly interactive graph builder for the TraceGuard Lineage Explorer."""

from __future__ import annotations

from typing import Any

import plotly.graph_objects as go


def _node_tier(node: dict[str, Any]) -> tuple[float, str]:
    ntype = str(node.get("node_type") or "DATASET")
    meta = node.get("metadata") or {}
    label = str(node.get("label") or "")

    if ntype == "PIPELINE":
        if "mart" in label or "gold" in label:
            return 4.0, "PIPELINE"
        return 1.0, "PIPELINE"

    layer = str(meta.get("storage_layer") or "EXTERNAL").upper()
    if layer in {"RAW", "STAGING", "EXTERNAL"}:
        return 0.0, layer
    if layer == "BRONZE":
        return 2.0, layer
    if layer == "QUARANTINE":
        return 2.35, layer
    if layer == "SILVER":
        return 3.0, layer
    if layer == "GOLD":
        return 5.0, layer
    return 3.0, layer


_LAYER_COLORS: dict[str, str] = {
    "RAW": "#3B82F6",
    "STAGING": "#60A5FA",
    "BRONZE": "#B45309",
    "SILVER": "#0891B2",
    "QUARANTINE": "#EA580C",
    "GOLD": "#10B981",
    "PIPELINE": "#6366F1",
    "EXTERNAL": "#64748B",
}


def build_lineage_plotly_figure(
    subgraph: dict[str, Any],
    *,
    latest_versions_by_ds: dict[str, dict[str, Any]] | None = None,
    impacted_statuses: dict[str, str] | None = None,
    center_node: str | None = None,
) -> go.Figure:
    """Construct a clean layered Plotly DAG figure without overlapping labels."""
    nodes = list(subgraph.get("nodes") or [])
    edges = list(subgraph.get("edges") or [])
    versions_map = latest_versions_by_ds or {}
    impact_map = impacted_statuses or {}

    if not nodes:
        fig = go.Figure()
        fig.update_layout(title="No lineage nodes available for current selection", height=360)
        return fig

    # Group nodes into horizontal x-tiers and spread evenly along y
    tiers: dict[float, list[dict[str, Any]]] = {}
    for n in nodes:
        x_val, _ = _node_tier(n)
        tiers.setdefault(x_val, []).append(n)

    pos: dict[str, tuple[float, float]] = {}
    for x_val, tier_nodes in sorted(tiers.items()):
        tier_nodes.sort(key=lambda item: str(item["label"]))
        count = len(tier_nodes)
        for idx, node in enumerate(tier_nodes):
            y_val = (count - 1) / 2.0 - float(idx)
            pos[str(node["node_id"])] = (x_val, y_val)

    edge_traces: list[go.Scatter] = []
    for e in edges:
        src = str(e["source_node_id"])
        tgt = str(e["target_node_id"])
        if src not in pos or tgt not in pos:
            continue
        x0, y0 = pos[src]
        x1, y1 = pos[tgt]
        rel = str(e.get("relationship_type") or "")
        origin = str(e.get("origin") or "DECLARED")
        dash = "dot" if origin == "DECLARED" else "solid"
        color = "#EA580C" if rel == "QUARANTINES" else "#94A3B8"
        edge_traces.append(
            go.Scatter(
                x=[x0, x1],
                y=[y0, y1],
                mode="lines",
                line=dict(width=2, color=color, dash=dash),
                hoverinfo="text",
                text=[f"{src} --[{rel} ({origin})]--> {tgt}"] * 2,
                showlegend=False,
            )
        )

    # Group markers by visual category for clean legend differentiation
    groups: dict[str, dict[str, Any]] = {}
    for n in nodes:
        nid = str(n["node_id"])
        label = str(n["label"])
        meta = n.get("metadata") or {}
        _, layer_or_type = _node_tier(n)
        latest_v = versions_map.get(label) if n.get("node_type") == "DATASET" else None
        ver_status = str(latest_v.get("version_status") or "") if latest_v else ""
        impact_cls = impact_map.get(label, "")

        category = layer_or_type
        color = _LAYER_COLORS.get(layer_or_type, "#64748B")
        symbol = "square" if layer_or_type == "PIPELINE" else "circle"
        border_color = "#FFFFFF"
        border_width = 1.5

        if ver_status in {"INVALID", "QUARANTINED"}:
            category = f"FAILED_{ver_status}"
            color = "#DC2626"
            symbol = "diamond"
            border_color = "#7F1D1D"
            border_width = 2.5
        elif impact_cls == "CONFIRMED_IMPACTED":
            border_color = "#DC2626"
            border_width = 3.5
            category = "CONFIRMED_IMPACTED"
        elif impact_cls == "POTENTIALLY_IMPACTED":
            border_color = "#F59E0B"
            border_width = 3.0
            category = "POTENTIALLY_IMPACTED"

        if center_node and (nid == center_node or label == center_node):
            border_color = "#FACC15"
            border_width = 3.5

        hover_lines = [f"<b>{label}</b> ({n.get('node_type')})"]
        if n.get("node_type") == "DATASET":
            hover_lines.append(f"Layer: {layer_or_type} | Format: {meta.get('file_format', '-')}")
            if meta.get("row_count") is not None:
                hover_lines.append(f"Rows: {meta['row_count']}")
            if latest_v:
                hover_lines.append(
                    f"Latest Version: {latest_v['dataset_version_id']} ({ver_status})"
                )
        if impact_cls:
            hover_lines.append(f"Impact Status: {impact_cls}")

        grp = groups.setdefault(
            category,
            {
                "x": [],
                "y": [],
                "text": [],
                "hover": [],
                "color": color,
                "symbol": symbol,
                "line_colors": [],
                "line_widths": [],
            },
        )
        x_val, y_val = pos[nid]
        grp["x"].append(x_val)
        grp["y"].append(y_val)
        grp["text"].append(label)
        grp["hover"].append("<br>".join(hover_lines))
        grp["line_colors"].append(border_color)
        grp["line_widths"].append(border_width)

    node_traces: list[go.Scatter] = []
    for cat_name, g in groups.items():
        node_traces.append(
            go.Scatter(
                x=g["x"],
                y=g["y"],
                mode="markers+text",
                name=cat_name,
                text=g["text"],
                textposition="top center",
                hoverinfo="text",
                hovertext=g["hover"],
                marker=dict(
                    size=18,
                    color=g["color"],
                    symbol=g["symbol"],
                    line=dict(color=g["line_colors"], width=g["line_widths"]),
                ),
            )
        )

    fig = go.Figure(data=[*edge_traces, *node_traces])
    fig.update_layout(
        title="TraceGuard Interactive Data Lineage Graph (Dataset -> Pipeline -> Dataset)",
        height=440,
        xaxis=dict(showgrid=False, zeroline=False, showticklabels=False, range=[-0.6, 5.6]),
        yaxis=dict(showgrid=False, zeroline=False, showticklabels=False),
        legend=dict(orientation="h", yanchor="bottom", y=-0.18, xanchor="center", x=0.5),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=20, r=20, t=45, b=60),
    )
    return fig
