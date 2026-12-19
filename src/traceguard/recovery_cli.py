"""Typer CLI command group ``traceguard recovery`` for Phase 5 deterministic recovery."""

from __future__ import annotations

from pathlib import Path

import typer
from rich import box
from rich.console import Console
from rich.table import Table

from traceguard.config.loader import ConfigurationError, load_config
from traceguard.recovery.approval import ApprovalError
from traceguard.recovery.audit import RecoveryLockConflictError
from traceguard.recovery.executor import RecoveryExecutionError
from traceguard.recovery.registry import RecoveryNotSupportedError
from traceguard.recovery.service import RecoveryService

recovery_app = typer.Typer(
    name="recovery",
    help="Deterministic Recovery, Human-Approved Execution, & Historical Replay (Phase 5).",
    no_args_is_help=True,
    add_completion=False,
)
console = Console(width=155)


def _svc_or_exit(project_root: Path | None) -> RecoveryService:
    try:
        cfg = load_config(project_root)
    except ConfigurationError as exc:
        console.print(f"[red]Configuration error:[/red] {exc}")
        raise typer.Exit(code=1) from exc
    return RecoveryService(cfg)


@recovery_app.command("actions")
def list_actions(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """List allowlisted deterministic recovery actions."""
    svc = _svc_or_exit(project_root)
    table = Table(title="TraceGuard Allowlisted Recovery Actions", box=box.ASCII)
    table.add_column("Action", no_wrap=True)
    table.add_column("Risk", no_wrap=True)
    table.add_column("Mutates Data", no_wrap=True)
    table.add_column("Window Replay", no_wrap=True)
    table.add_column("Description")
    for sp in svc.supported_actions():
        table.add_row(
            sp.action.value,
            sp.risk_level,
            "YES" if sp.modifies_business_outputs else "NO (Read-Only)",
            "YES" if sp.supports_window_replay else "NO",
            sp.description,
        )
    console.print(table)


@recovery_app.command("plan")
def create_plan_cmd(
    incident: str = typer.Option(..., "--incident", help="Incident ID."),
    action: str = typer.Option(..., "--action", help="Allowlisted recovery action."),
    pipeline: str | None = typer.Option(None, "--pipeline", help="Optional target pipeline."),
    dataset: str | None = typer.Option(None, "--dataset", help="Optional target dataset ID."),
    window_start: str | None = typer.Option(
        None, "--window-start", help="Optional ISO-8601 window start for partial replay."
    ),
    window_end: str | None = typer.Option(
        None, "--window-end", help="Optional ISO-8601 window end for partial replay."
    ),
    operator: str = typer.Option("local_operator", "--operator", help="Operator label."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Create and persist a deterministic, hashed recovery plan."""
    svc = _svc_or_exit(project_root)
    try:
        plan = svc.create_plan(
            incident_id=incident,
            action=action,
            affected_pipeline=pipeline,
            target_dataset_id=dataset,
            replay_window_start=window_start,
            replay_window_end=window_end,
            operator_label=operator,
        )
    except (ValueError, RecoveryNotSupportedError) as exc:
        console.print(f"[red]Plan creation blocked:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    console.print(
        f"Plan Created: {plan.plan_id} | Incident={plan.incident_id} | "
        f"Action={plan.recovery_action.value} | Status={plan.plan_status.value} | "
        f"Preconditions={plan.preconditions.overall_status.value} | Risk={plan.risk_level}"
    )
    console.print(f"Plan Hash:  {plan.plan_hash}")
    console.print(f"Expires At: {plan.expiration_timestamp}")
    console.print(f"Order:      {' -> '.join(plan.execution_order)}")
    console.print(f"Datasets:   {', '.join(plan.affected_datasets)}")
    if plan.unsupported_operations:
        console.print(
            f"[yellow]Blocked / Unsupported:[/yellow] {'; '.join(plan.unsupported_operations)}"
        )


@recovery_app.command("inspect")
def inspect_plan_cmd(
    plan_id: str = typer.Option(..., "--plan", help="Recovery plan ID."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect full details, preconditions, and steps of a recovery plan."""
    svc = _svc_or_exit(project_root)
    plan = svc.repo.get_plan(plan_id)
    if plan is None:
        console.print(f"[red]Recovery plan not found:[/red] {plan_id}")
        raise typer.Exit(code=1)
    console.print(
        f"[bold]{plan.plan_id}[/bold] | Incident={plan.incident_id} | "
        f"Action={plan.recovery_action.value} | Status={plan.plan_status.value} | "
        f"Hash={plan.plan_hash[:16]}... | Expires={plan.expiration_timestamp}"
    )
    console.print(f"Execution Order: {' -> '.join(plan.execution_order)}")
    console.print(f"Backups Needed:  {', '.join(plan.output_backup_requirements) or 'NONE'}")
    if plan.ai_advisory_summary:
        console.print(f"AI Advisory (Non-Authoritative): {plan.ai_advisory_summary}")

    table = Table(title="Precondition Checks", box=box.ASCII)
    table.add_column("Check")
    table.add_column("Status", no_wrap=True)
    table.add_column("Message")
    for chk in plan.preconditions.checks:
        table.add_row(chk.check_name, chk.status.value, chk.message)
    console.print(table)


@recovery_app.command("dry-run")
def dry_run_cmd(
    plan_id: str = typer.Option(..., "--plan", help="Recovery plan ID."),
    operator: str = typer.Option("local_operator", "--operator", help="Operator label."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Execute a strictly read-only DRY_RUN_ONLY preview without modifying business datasets."""
    svc = _svc_or_exit(project_root)
    try:
        preview = svc.run_dry_run(plan_id, operator_label=operator)
    except ValueError as exc:
        console.print(f"[red]{exc}[/red]")
        raise typer.Exit(code=1) from exc

    console.print(
        f"[{preview.mode}] {preview.dry_run_id} | Plan={preview.plan_id} | "
        f"Action={preview.recovery_action.value} | Risk={preview.risk_level}"
    )
    console.print(f"Execution Order: {', '.join(preview.execution_order)}")
    console.print(f"Modified Files:  {', '.join(preview.potentially_modified_files) or 'NONE'}")
    console.print(f"Expected Outcome:{preview.expected_outcome}")
    console.print(
        f"Preconditions:   PASSED={len(preview.passed_preconditions)}, "
        f"FAILED={len(preview.failed_preconditions)}, "
        f"MANUAL_REVIEW={len(preview.manual_review_preconditions)}"
    )


@recovery_app.command("validate")
def validate_plan_cmd(
    plan_id: str = typer.Option(..., "--plan", help="Recovery plan ID."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Revalidate preconditions and detect stale fingerprints on a plan."""
    svc = _svc_or_exit(project_root)
    try:
        rep = svc.validate_plan(plan_id)
    except ValueError as exc:
        console.print(f"[red]{exc}[/red]")
        raise typer.Exit(code=1) from exc
    console.print(f"Plan {plan_id} Revalidation: {rep.overall_status.value}")
    if rep.stale_reason:
        console.print(f"[red]STALE:[/red] {rep.stale_reason}")
    for c in rep.checks:
        console.print(f"  - [{c.status.value}] {c.check_name}: {c.message}")


@recovery_app.command("approve")
def approve_plan_cmd(
    plan_id: str = typer.Option(..., "--plan", help="Recovery plan ID."),
    operator: str = typer.Option(..., "--operator", help="Local operator label."),
    phrase: str | None = typer.Option(
        None,
        "--phrase",
        help="Exact confirmation phrase 'APPROVE PLAN <PLAN_ID>' (prompts if omitted).",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Record explicit single-use human approval bound to an immutable plan hash."""
    svc = _svc_or_exit(project_root)
    plan = svc.repo.get_plan(plan_id)
    if plan is None:
        console.print(f"[red]Recovery plan not found:[/red] {plan_id}")
        raise typer.Exit(code=1)

    entered = (
        phrase
        if phrase is not None
        else typer.prompt(f"Enter exact phrase 'APPROVE PLAN {plan_id}' to confirm")
    )
    try:
        rec = svc.approve_plan(plan_id, operator_label=operator, approval_phrase=entered)
    except (ApprovalError, ValueError) as exc:
        console.print(f"[red]Approval rejected:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    console.print(
        f"Approved: {rec.approval_id} | Plan={rec.plan_id} | Operator={rec.operator_label} | "
        f"Hash={rec.plan_hash[:16]}... | Expires={rec.expiration_timestamp}"
    )


@recovery_app.command("execute")
def execute_plan_cmd(
    plan_id: str = typer.Option(..., "--plan", help="Approved recovery plan ID."),
    operator: str | None = typer.Option(None, "--operator", help="Optional operator override."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Execute a human-approved, hash-verified recovery plan safely."""
    svc = _svc_or_exit(project_root)
    try:
        rec = svc.execute_plan(plan_id, operator_label=operator)
    except (
        ApprovalError,
        RecoveryExecutionError,
        RecoveryLockConflictError,
        RecoveryNotSupportedError,
        ValueError,
    ) as exc:
        console.print(f"[red]Execution blocked:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    console.print(
        f"Execution {rec.execution_id} | Plan={rec.plan_id} | "
        f"Status={rec.execution_status.value} | Reconciliation={rec.reconciliation_status.value}"
    )
    if rec.error_message:
        console.print(f"[red]Error:[/red] {rec.error_message}")
    if rec.backup_locations:
        console.print(f"Backups: {', '.join(rec.backup_locations)}")
    if rec.output_versions_json:
        console.print(f"Output Versions: {rec.output_versions_json}")


@recovery_app.command("status")
def execution_status_cmd(
    execution: str = typer.Option(..., "--execution", help="Recovery execution ID."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect status, step results, backups, & reconciliation details of a recovery execution."""
    svc = _svc_or_exit(project_root)
    rec = svc.repo.get_execution(execution)
    if rec is None:
        console.print(f"[red]Recovery execution not found:[/red] {execution}")
        raise typer.Exit(code=1)
    console.print(
        f"{rec['execution_id']} | Plan={rec['plan_id']} | Action={rec['action_type']} | "
        f"Status={rec['execution_status']} | Reconcile={rec['reconciliation_status']}"
    )
    if rec.get("steps"):
        table = Table(title="Execution Steps", box=box.ASCII)
        table.add_column("#", justify="right")
        table.add_column("Step")
        table.add_column("Status", no_wrap=True)
        table.add_column("Details")
        for s in rec["steps"]:
            table.add_row(str(s["step_index"]), s["step_name"], s["status"], s["details"])
        console.print(table)


@recovery_app.command("history")
def recovery_history_cmd(
    incident: str | None = typer.Option(None, "--incident", help="Optional incident ID filter."),
    limit: int = typer.Option(25, "--limit", min=1, max=200),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """View recovery plans and executions."""
    svc = _svc_or_exit(project_root)
    plans = svc.repo.list_plans(incident_id=incident, limit=limit)
    execs = svc.repo.list_executions(incident_id=incident, limit=limit)
    if not plans and not execs:
        console.print("No recovery plans or executions recorded.")
        return

    if plans:
        pt = Table(title=f"Recovery Plans ({len(plans)})", box=box.ASCII)
        pt.add_column("Plan ID", no_wrap=True)
        pt.add_column("Incident", no_wrap=True)
        pt.add_column("Action", no_wrap=True)
        pt.add_column("Pipeline", no_wrap=True)
        pt.add_column("Status", no_wrap=True)
        pt.add_column("Created (UTC)")
        for p in plans:
            pt.add_row(
                p["plan_id"],
                p["incident_id"],
                p["recovery_action"],
                p["affected_pipeline"],
                p["plan_status"],
                str(p["generated_timestamp"])[:19],
            )
        console.print(pt)

    if execs:
        et = Table(title=f"Recovery Executions ({len(execs)})", box=box.ASCII)
        et.add_column("Execution ID", no_wrap=True)
        et.add_column("Plan ID", no_wrap=True)
        et.add_column("Action", no_wrap=True)
        et.add_column("Status", no_wrap=True)
        et.add_column("Reconcile", no_wrap=True)
        et.add_column("Started (UTC)")
        for e in execs:
            et.add_row(
                e["execution_id"],
                e["plan_id"],
                e["action_type"],
                e["execution_status"],
                e["reconciliation_status"],
                str(e["started_timestamp"])[:19],
            )
        console.print(et)


@recovery_app.command("versions")
def dataset_versions_cmd(
    dataset: str = typer.Option(..., "--dataset", help="Dataset ID (e.g. silver.orders)."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect historical dataset versions and verified physical artifact restorability."""
    svc = _svc_or_exit(project_root)
    rows = svc.list_dataset_versions(dataset)
    if not rows:
        console.print(f"No recorded versions found for dataset '{dataset}'.")
        return
    table = Table(title=f"Dataset Versions & Restore Integrity ({dataset})", box=box.ASCII)
    table.add_column("Version ID", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Rows", justify="right")
    table.add_column("Fingerprint", no_wrap=True)
    table.add_column("Restorable", no_wrap=True)
    table.add_column("Artifact / Verification Note")
    for r in rows:
        table.add_row(
            r["dataset_version_id"],
            r["version_status"],
            str(r["record_count"]),
            str(r.get("content_fingerprint") or "-"),
            "YES" if r["restorable"] else "NO",
            r["artifact_note"],
        )
    console.print(table)


@recovery_app.command("restore-plan")
def create_restore_plan_cmd(
    dataset: str = typer.Option(..., "--dataset", help="Dataset ID to restore."),
    version: str = typer.Option(..., "--version", help="Previous VALID version ID."),
    incident: str | None = typer.Option(
        None, "--incident", help="Incident ID (defaults to latest incident)."
    ),
    operator: str = typer.Option("local_operator", "--operator", help="Operator label."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Create an explicit plan to restore a verified previous VALID dataset version."""
    svc = _svc_or_exit(project_root)
    target_inc = incident
    if not target_inc:
        all_inc = svc.planner.meta_repo.list_incidents(limit=10)
        if not all_inc:
            console.print("[red]No incidents found; pass --incident explicitly.[/red]")
            raise typer.Exit(code=1)
        target_inc = str(all_inc[0]["incident_id"])
    try:
        plan = svc.create_restore_plan(
            incident_id=target_inc,
            dataset_id=dataset,
            version_id=version,
            operator_label=operator,
        )
    except (ValueError, RecoveryNotSupportedError) as exc:
        console.print(f"[red]Restore plan error:[/red] {exc}")
        raise typer.Exit(code=1) from exc
    console.print(
        f"Restore Plan: {plan.plan_id} | Dataset={dataset} | Version={version} | "
        f"Status={plan.plan_status.value} | Hash={plan.plan_hash[:16]}..."
    )
