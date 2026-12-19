"""Typer CLI command group ``traceguard lineage`` for Phase 3 data lineage & impact."""

from __future__ import annotations

import json
from pathlib import Path

import typer
from rich import box
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from traceguard.config.loader import ConfigurationError, load_config
from traceguard.lineage.column_lineage import ColumnLineageService
from traceguard.lineage.graph import LineageGraph
from traceguard.lineage.impact_analyzer import ImpactAnalyzer
from traceguard.lineage.registry import DatasetRegistry
from traceguard.metadata.lineage_repository import LineageMetadataRepository

lineage_app = typer.Typer(
    name="lineage",
    help="Data Lineage, Dependency Graph, Versioning, and Impact Analysis commands (Phase 3).",
    no_args_is_help=True,
    add_completion=False,
)
console = Console(width=160)


def _load_or_exit(project_root: Path | None):
    try:
        return load_config(project_root)
    except ConfigurationError as exc:
        console.print(f"[red]Configuration error:[/red] {exc}")
        raise typer.Exit(code=1) from exc


def _ensure_synced_repo(cfg) -> LineageMetadataRepository:
    repo = LineageMetadataRepository(cfg.storage.metadata_db)
    if not repo.list_datasets():
        DatasetRegistry(cfg, repo).discover_and_register_all()
        ColumnLineageService(cfg, repo).sync_declared_mappings()
    elif not repo.list_edges():
        DatasetRegistry(cfg, repo).sync_static_edges()
        ColumnLineageService(cfg, repo).sync_declared_mappings()
    elif not repo.list_column_mappings():
        ColumnLineageService(cfg, repo).sync_declared_mappings()
    return repo


@lineage_app.command("discover")
def discover_datasets(
    include_staging: bool = typer.Option(
        False, "--include-staging", help="Also scan data/staging/ CSV files."
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Discover and register Raw/Bronze/Silver/Quarantine/Gold datasets & static lineage."""
    cfg = _load_or_exit(project_root)
    repo = LineageMetadataRepository(cfg.storage.metadata_db)
    res = DatasetRegistry(cfg, repo).discover_and_register_all(include_staging=include_staging)
    cols_synced = ColumnLineageService(cfg, repo).sync_declared_mappings()
    inc_synced = ImpactAnalyzer(cfg, repo).sync_all_existing_incident_impacts()
    console.print(
        f"Lineage discovery complete: registered={res.registered_datasets}, "
        f"updated={res.updated_datasets}, schema_changes={len(res.schema_changes)}, "
        f"declared_edges={res.declared_edges_synced}, column_mappings={cols_synced}, "
        f"incidents_linked={inc_synced}."
    )
    if res.schema_changes:
        for chg in res.schema_changes:
            console.print(
                f"  [yellow]Schema change:[/yellow] {chg['dataset_id']} "
                f"{chg['previous_fingerprint']} -> {chg['new_fingerprint']}"
            )


@lineage_app.command("datasets")
def list_datasets(
    layer: str | None = typer.Option(
        None, "--layer", help="Filter by storage layer (RAW, BRONZE, SILVER, QUARANTINE, GOLD)."
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Display registered datasets and schema fingerprints."""
    cfg = _load_or_exit(project_root)
    repo = _ensure_synced_repo(cfg)
    rows = repo.list_datasets(storage_layer=layer)
    if not rows:
        console.print("No datasets registered. Run 'traceguard lineage discover'.")
        return

    table = Table(title=f"Registered Lineage Datasets ({len(rows)})", box=box.ASCII)
    table.add_column("Dataset ID", no_wrap=True)
    table.add_column("Layer", no_wrap=True)
    table.add_column("Format", no_wrap=True)
    table.add_column("Cols", justify="right")
    table.add_column("Rows", justify="right")
    table.add_column("Schema FP", no_wrap=True)
    table.add_column("Biz Out", no_wrap=True)
    table.add_column("Provenance", no_wrap=True)
    table.add_column("Canonical Path")

    for r in rows:
        table.add_row(
            r["dataset_id"],
            r["storage_layer"],
            r["file_format"],
            str(len(r["detected_columns"])),
            str(r["row_count"]) if r["row_count"] is not None else "-",
            r.get("schema_fingerprint") or "-",
            "YES" if r["business_output"] else "NO",
            r["business_data_provenance"],
            r["canonical_path"],
        )
    console.print(table)


@lineage_app.command("graph")
def show_graph_summary(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Display directed lineage graph summary, edges, and diagnostics."""
    cfg = _load_or_exit(project_root)
    repo = _ensure_synced_repo(cfg)
    graph = LineageGraph.from_repository(repo)
    exported = graph.export_dict()
    summary = exported["summary"]

    console.print(
        f"Lineage Graph: datasets={summary['dataset_nodes']}, "
        f"pipelines={summary['pipeline_nodes']}, edges={summary['edges']}, "
        f"column_mappings={summary['column_mappings']}, "
        f"cycles={summary['cycles_detected']}, "
        f"isolated={len(summary['isolated_datasets'])}"
    )

    table = Table(title="Lineage Edges (Dataset <-> Pipeline)", box=box.ASCII)
    table.add_column("Source Node", no_wrap=True)
    table.add_column("Relationship", no_wrap=True)
    table.add_column("Target Node", no_wrap=True)
    table.add_column("Pipeline", no_wrap=True)
    table.add_column("Origin", no_wrap=True)
    for e in exported["edges"]:
        table.add_row(
            e["source_node_id"],
            e["relationship_type"],
            e["target_node_id"],
            e["pipeline_name"],
            e["origin"],
        )
    console.print(table)


@lineage_app.command("inspect")
def inspect_dataset(
    dataset: str = typer.Option(..., "--dataset", help="Dataset ID (e.g. silver.orders)."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect a registered dataset's schema, versions, and column mappings."""
    cfg = _load_or_exit(project_root)
    repo = _ensure_synced_repo(cfg)
    ds = repo.get_dataset(dataset)
    if ds is None:
        console.print(f"[red]Dataset not found:[/red] {dataset}")
        raise typer.Exit(code=1)

    versions = repo.list_dataset_versions(dataset, limit=10)
    col_maps = repo.list_column_mappings(dataset_id=dataset)
    console.print(
        f"[bold]{ds['dataset_id']}[/bold] ({ds['storage_layer']} | {ds['file_format']}) "
        f"path={ds['canonical_path']} rows={ds.get('row_count')} "
        f"schema_fp={ds.get('schema_fingerprint')} provenance={ds['business_data_provenance']}"
    )
    console.print(f"Columns ({len(ds['detected_columns'])}): {', '.join(ds['detected_columns'])}")
    console.print(f"Recorded versions: {len(versions)} | Column mappings: {len(col_maps)}")
    if versions:
        latest = versions[0]
        console.print(
            f"Latest version: {latest['dataset_version_id']} status={latest['version_status']} "
            f"run={latest['producing_run_id']} rows={latest['record_count']}"
        )


def _print_traversal(title: str, items: list[dict]) -> None:
    if not items:
        console.print(f"{title}: none found.")
        return
    table = Table(title=title, box=box.ASCII)
    table.add_column("Depth", justify="right")
    table.add_column("Type", no_wrap=True)
    table.add_column("Asset ID", no_wrap=True)
    table.add_column("Relationship", no_wrap=True)
    table.add_column("Origin", no_wrap=True)
    table.add_column("Path")
    for item in items:
        table.add_row(
            str(item["depth"]),
            item["node_type"],
            item["label"],
            item["relationship_type"],
            item["path_origin"],
            escape(" -> ".join(item["path"])),
        )
    console.print(table)


@lineage_app.command("upstream")
def show_upstream(
    dataset: str = typer.Option(..., "--dataset", help="Dataset ID (e.g. gold.daily_revenue)."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Display all upstream datasets and pipelines contributing to a dataset."""
    cfg = _load_or_exit(project_root)
    repo = _ensure_synced_repo(cfg)
    graph = LineageGraph.from_repository(repo)
    _print_traversal(f"Upstream Lineage for {dataset}", graph.upstream(dataset))


@lineage_app.command("downstream")
def show_downstream(
    dataset: str = typer.Option(..., "--dataset", help="Dataset ID (e.g. raw.orders)."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Display all downstream pipelines and datasets depending on a dataset."""
    cfg = _load_or_exit(project_root)
    repo = _ensure_synced_repo(cfg)
    graph = LineageGraph.from_repository(repo)
    _print_traversal(f"Downstream Lineage for {dataset}", graph.downstream(dataset))


@lineage_app.command("impact")
def analyze_impact(
    dataset: str | None = typer.Option(None, "--dataset", help="Dataset ID root."),
    pipeline: str | None = typer.Option(None, "--pipeline", help="Pipeline name root."),
    incident: str | None = typer.Option(None, "--incident", help="Incident ID root."),
    run: str | None = typer.Option(None, "--run", help="Pipeline run ID root."),
    column: str | None = typer.Option(
        None, "--column", help="Column root (<dataset_id>:<column_name>)."
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Calculate intelligent downstream impact for a dataset, pipeline, incident, or column."""
    cfg = _load_or_exit(project_root)
    repo = _ensure_synced_repo(cfg)
    analyzer = ImpactAnalyzer(cfg, repo)
    try:
        snap = analyzer.analyze(
            dataset_id=dataset,
            pipeline_name=pipeline,
            run_id=run,
            incident_id=incident,
            column_id=column,
            persist_snapshot=True,
        )
    except ValueError as exc:
        console.print(f"[red]Impact analysis error:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    console.print(
        f"[bold]Impact Snapshot {snap.snapshot_id}[/bold] | "
        f"Root: {snap.root_asset_type} `{snap.root_asset_id}` | "
        f"Direct DS: {len(snap.direct_downstream_datasets)} | "
        f"Transitive DS: {len(snap.transitive_downstream_datasets)} | "
        f"Pipelines: {len(snap.affected_pipelines)} | "
        f"Business Outputs: {len(snap.affected_business_outputs)} | "
        f"Max Depth: {snap.max_impact_depth}"
    )

    if snap.impacted_items:
        table = Table(title="Downstream Impact Breakdown", box=box.ASCII)
        table.add_column("Asset ID", no_wrap=True)
        table.add_column("Type", no_wrap=True)
        table.add_column("Operational", no_wrap=True)
        table.add_column("Data Impact", no_wrap=True)
        table.add_column("Validity", no_wrap=True)
        table.add_column("Stale", no_wrap=True)
        table.add_column("Preserved Valid", no_wrap=True)
        table.add_column("Depth", justify="right")
        table.add_column("Path")
        table.add_column("Evidence / Explanation")
        for item in snap.impacted_items:
            table.add_row(
                item.asset_id,
                item.asset_type,
                item.operational_status.value,
                item.impact_classification.value,
                item.dataset_validity or "-",
                "YES" if item.is_stale else "NO",
                item.preserved_valid_version_id or "-",
                str(item.impact_depth),
                escape(item.dependency_path),
                escape(item.explanation),
            )
        console.print(table)
    else:
        console.print("No downstream impacted assets found.")

    if snap.affected_columns:
        console.print(f"Affected columns ({len(snap.affected_columns)}):")
        for col in snap.affected_columns[:20]:
            console.print(f"  - {col}")


@lineage_app.command("versions")
def show_versions(
    dataset: str = typer.Option(..., "--dataset", help="Dataset ID (e.g. silver.orders)."),
    limit: int = typer.Option(20, "--limit", min=1, max=200),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """View historical dataset versions produced across pipeline executions."""
    cfg = _load_or_exit(project_root)
    repo = _ensure_synced_repo(cfg)
    versions = repo.list_dataset_versions(dataset, limit=limit)
    if not versions:
        console.print(f"No versions recorded yet for dataset '{dataset}'.")
        return

    table = Table(title=f"Version History: {dataset}", box=box.ASCII)
    table.add_column("Version ID", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Pipeline", no_wrap=True)
    table.add_column("Run ID", no_wrap=True)
    table.add_column("Rows", justify="right")
    table.add_column("Schema FP", no_wrap=True)
    table.add_column("Content FP", no_wrap=True)
    table.add_column("Created At (UTC)", no_wrap=True)
    for v in versions:
        table.add_row(
            v["dataset_version_id"],
            v["version_status"],
            v["producing_pipeline"],
            v["producing_run_id"],
            str(v["record_count"]),
            v.get("schema_fingerprint") or "-",
            v.get("content_fingerprint") or "-",
            str(v["created_timestamp"])[:19],
        )
    console.print(table)


@lineage_app.command("export")
def export_graph(
    output: Path | None = typer.Option(None, "--output", help="Optional JSON file output path."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Export the full dataset/pipeline/column lineage graph as JSON."""
    cfg = _load_or_exit(project_root)
    repo = _ensure_synced_repo(cfg)
    payload = LineageGraph.from_repository(repo).export_dict()
    text = json.dumps(payload, indent=2)
    if output is not None:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(text, encoding="utf-8")
        console.print(f"Exported lineage graph JSON to {output}")
    else:
        console.print(text)
