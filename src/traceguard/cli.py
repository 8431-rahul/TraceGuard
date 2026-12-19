"""Typer command-line interface for TraceGuard."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import typer
from rich import box
from rich.console import Console
from rich.table import Table

from traceguard.ai_cli import ai_app
from traceguard.chaos_lab.injector import FaultScenario
from traceguard.config.loader import ConfigurationError, load_config
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.lineage_cli import lineage_app
from traceguard.metadata.repository import MetadataRepository
from traceguard.ml_cli import ml_app
from traceguard.monitoring.health import collect_system_health
from traceguard.pipelines.runner import DependencyCycleError, run_all_pipelines
from traceguard.recovery_cli import recovery_app
from traceguard.spark_cli import spark_app
from traceguard.streaming_cli import streaming_app

app = typer.Typer(
    name="traceguard",
    help=(
        "TraceGuard - Observability, ML, Lineage, AI, Recovery, Streaming & "
        "Lakehouse CLI (Phases 1-8)."
    ),
    no_args_is_help=True,
    add_completion=False,
)
app.add_typer(ml_app, name="ml")
app.add_typer(lineage_app, name="lineage")
app.add_typer(ai_app, name="ai")
app.add_typer(recovery_app, name="recovery")
app.add_typer(streaming_app, name="streaming")
app.add_typer(spark_app, name="spark")
console = Console(width=140)


def _load_or_exit(project_root: Path | None):
    try:
        return load_config(project_root)
    except ConfigurationError as exc:
        console.print(f"[red]Configuration error:[/red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command("init-demo-data")
def init_demo_data(
    seed: int = typer.Option(42, "--seed", help="Deterministic random seed."),
    days: int = typer.Option(30, "--days", min=1, help="Days of historical order data."),
    customers: int = typer.Option(
        5000,
        "--customers",
        min=10,
        help="Number of synthetic customers to generate.",
    ),
    orders: int = typer.Option(
        30000,
        "--orders",
        min=10,
        help="Number of synthetic orders to generate.",
    ),
    project_root: Path | None = typer.Option(
        None,
        "--project-root",
        help="Optional TraceGuard project root path.",
    ),
) -> None:
    """Generate deterministic synthetic e-commerce CSV datasets in data/raw/."""
    cfg = _load_or_exit(project_root)
    cfg.storage.ensure_directories()

    summary = generate_demo_data(
        cfg.storage.raw_dir,
        seed=seed,
        days=days,
        num_customers=customers,
        num_orders=orders,
    )
    console.print(
        f"Generated synthetic demo data (seed={summary.seed}, days={summary.days}):\n"
        f"  Customers: {summary.customers_count} -> {summary.customers_path}\n"
        f"  Orders:    {summary.orders_count} -> {summary.orders_path}"
    )


@app.command("run-all")
def run_all(
    fault: str | None = typer.Option(
        None,
        "--fault",
        help="Optional Chaos Lab fault: schema_drift, null_spike, duplicate_burst, volume_drop.",
    ),
    target: str = typer.Option(
        "orders_ingestion",
        "--target",
        help="Target pipeline when --fault is specified.",
    ),
    seed: int = typer.Option(42, "--seed", help="Deterministic seed for fault injection."),
    project_root: Path | None = typer.Option(
        None,
        "--project-root",
        help="Optional TraceGuard project root path.",
    ),
) -> None:
    """Execute all configured pipelines in dependency order."""
    cfg = _load_or_exit(project_root)

    if fault is not None:
        try:
            FaultScenario(fault)
        except ValueError as exc:
            valid = ", ".join(s.value for s in FaultScenario)
            console.print(f"[red]Invalid fault '{fault}'.[/red] Valid options: {valid}")
            raise typer.Exit(code=1) from exc

    try:
        records = run_all_pipelines(
            config=cfg,
            fault=fault,
            fault_target=target,
            seed=seed,
        )
    except (FileNotFoundError, ValueError, DependencyCycleError) as exc:
        console.print(f"[red]Pipeline execution error:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    table = Table(title="TraceGuard Pipeline Run Summary", box=box.ASCII)
    table.add_column("Pipeline", no_wrap=True)
    table.add_column("Run ID", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Read", justify="right")
    table.add_column("Written", justify="right")
    table.add_column("Invalid", justify="right")
    table.add_column("Null %", justify="right")
    table.add_column("Dup %", justify="right")
    table.add_column("Duration (s)", justify="right")
    table.add_column("Fault", no_wrap=True)

    has_failure = False
    for rec in records:
        if rec.execution_status == "FAILED":
            has_failure = True
        table.add_row(
            rec.pipeline_name,
            rec.run_id,
            rec.execution_status,
            str(rec.records_read),
            str(rec.records_written),
            str(rec.number_of_invalid_records),
            f"{rec.null_percentage:.2f}",
            f"{rec.duplicate_percentage:.2f}",
            f"{rec.execution_duration or 0.0:.3f}",
            rec.injected_fault or "-",
        )

    console.print(table)
    if has_failure:
        console.print(
            "[yellow]One or more pipelines failed. Run 'traceguard incidents' for details.[/yellow]"
        )
        raise typer.Exit(code=1)


@app.command("runs")
def list_runs(
    limit: int = typer.Option(20, "--limit", min=1, max=500, help="Maximum runs to display."),
    pipeline: str | None = typer.Option(None, "--pipeline", help="Filter by pipeline name."),
    project_root: Path | None = typer.Option(
        None,
        "--project-root",
        help="Optional TraceGuard project root path.",
    ),
) -> None:
    """View historical pipeline executions stored in SQLite."""
    cfg = _load_or_exit(project_root)
    repo = MetadataRepository(cfg.storage.metadata_db)
    rows = repo.list_runs(limit=limit, pipeline_name=pipeline)

    if not rows:
        console.print("No pipeline runs recorded yet. Run 'traceguard run-all' first.")
        return

    table = Table(title=f"Pipeline Run History (latest {len(rows)})", box=box.ASCII)
    table.add_column("Run ID", no_wrap=True)
    table.add_column("Pipeline", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Read", justify="right")
    table.add_column("Written", justify="right")
    table.add_column("Invalid", justify="right")
    table.add_column("Fault", no_wrap=True)
    table.add_column("Start (UTC)", no_wrap=True)

    for row in rows:
        table.add_row(
            row["run_id"],
            row["pipeline_name"],
            row["execution_status"],
            str(row["records_read"]),
            str(row["records_written"]),
            str(row["number_of_invalid_records"]),
            row.get("injected_fault") or "-",
            row["start_timestamp"][:19],
        )
    console.print(table)


@app.command("incidents")
def list_incidents(
    limit: int = typer.Option(20, "--limit", min=1, max=500, help="Maximum incidents to display."),
    status: str | None = typer.Option(
        None,
        "--status",
        help="Filter by incident status (OPEN, ACKNOWLEDGED, RESOLVED).",
    ),
    project_root: Path | None = typer.Option(
        None,
        "--project-root",
        help="Optional TraceGuard project root path.",
    ),
) -> None:
    """View operational incidents recorded in SQLite."""
    cfg = _load_or_exit(project_root)
    repo = MetadataRepository(cfg.storage.metadata_db)
    rows = repo.list_incidents(limit=limit, status=status)

    if not rows:
        console.print("No incidents recorded.")
        return

    table = Table(title=f"TraceGuard Incidents ({len(rows)})", box=box.ASCII)
    table.add_column("Incident ID", no_wrap=True)
    table.add_column("Pipeline", no_wrap=True)
    table.add_column("Type", no_wrap=True)
    table.add_column("Severity", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Observed At (UTC)", no_wrap=True)
    table.add_column("Description", overflow="fold")

    for row in rows:
        desc = row["description"]
        if len(desc) > 80:
            desc = desc[:77] + "..."
        table.add_row(
            row["incident_id"],
            row["pipeline_name"],
            row["incident_type"],
            row["severity"],
            row["incident_status"],
            row["observed_at"][:19],
            desc,
        )
    console.print(table)


@app.command("health")
def system_health(
    project_root: Path | None = typer.Option(
        None, "--project-root", help="Optional project root directory."
    ),
    min_free_gb: float = typer.Option(
        5.0, "--min-free-gb", help="Low-disk warning threshold in GB."
    ),
    json_output: bool = typer.Option(False, "--json", help="Emit JSON health report."),
) -> None:
    """Run lightweight availability & health checks across all 14 TraceGuard subsystems."""
    cfg = _load_or_exit(project_root)
    report = collect_system_health(cfg, min_free_gb_warning=min_free_gb)
    if json_output:
        console.print(report.model_dump_json(indent=2))
        return

    table = Table(
        title=f"TraceGuard System Health ({report.overall_status.value})",
        box=box.ASCII,
    )
    table.add_column("Subsystem", no_wrap=True)
    table.add_column("Category", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Latency ms", justify="right", no_wrap=True)
    table.add_column("Summary", overflow="fold")
    for comp in report.components:
        table.add_row(
            comp.component,
            comp.category,
            comp.status.value,
            f"{comp.latency_ms:.1f}",
            comp.summary,
        )
    console.print(table)


@app.command("dashboard")
def launch_dashboard(
    port: int = typer.Option(8501, "--port", help="Port for Streamlit server."),
) -> None:
    """Launch the TraceGuard Streamlit Data Operations Control Center."""
    app_path = Path(__file__).resolve().parent / "dashboard" / "app.py"
    if not app_path.is_file():
        console.print(f"[red]Dashboard entrypoint not found:[/red] {app_path}")
        raise typer.Exit(code=1)
    cmd = [
        sys.executable,
        "-m",
        "streamlit",
        "run",
        str(app_path),
        "--server.port",
        str(port),
    ]
    raise typer.Exit(code=subprocess.call(cmd))


if __name__ == "__main__":
    app()
