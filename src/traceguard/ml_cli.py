"""Typer CLI command group ``traceguard ml`` for Phase 2 anomaly detection."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import typer
from rich import box
from rich.console import Console
from rich.table import Table

from traceguard.anomaly_detection.evaluation import (
    AnomalyEvaluationService,
    summarize_evaluations_markdown,
)
from traceguard.anomaly_detection.isolation_forest import IsolationForestEngine
from traceguard.anomaly_detection.scoring import AnomalyScoringService
from traceguard.anomaly_detection.telemetry_generator import generate_and_store_history
from traceguard.config.loader import ConfigurationError, load_config
from traceguard.metadata.ml_repository import AnomalyMetadataRepository

ml_app = typer.Typer(
    name="ml",
    help="Machine Learning & Statistical Anomaly Detection commands (Phase 2).",
    no_args_is_help=True,
    add_completion=False,
)
console = Console(width=180)


def _load_or_exit(project_root: Path | None):
    try:
        return load_config(project_root)
    except ConfigurationError as exc:
        console.print(f"[red]Configuration error:[/red] {exc}")
        raise typer.Exit(code=1) from exc


@ml_app.command("generate-history")
def generate_history(
    days: int | None = typer.Option(
        None, "--days", min=30, help="Days of simulated history (defaults to config: 365)."
    ),
    seed: int = typer.Option(42, "--seed", help="Deterministic random seed."),
    project_root: Path | None = typer.Option(
        None, "--project-root", help="Optional TraceGuard project root path."
    ),
) -> None:
    """Generate isolated SIMULATED operational and business telemetry history."""
    cfg = _load_or_exit(project_root)
    cfg.storage.ensure_directories()
    repo = AnomalyMetadataRepository(cfg.storage.metadata_db)
    sim_cfg = cfg.anomaly_config.simulation
    effective_days = days if days is not None else sim_cfg.default_days

    summary = generate_and_store_history(
        repo,
        days=effective_days,
        seed=seed,
        train_ratio=sim_cfg.train_ratio,
        calibration_ratio=sim_cfg.calibration_ratio,
        replace_existing_simulated=True,
    )
    console.print(
        f"Generated SIMULATED historical telemetry (seed={summary.seed}, days={summary.days}, "
        f"range={summary.start_date}..{summary.end_date}):\n"
        f"  Split (days):     train={summary.train_days}, cal={summary.calibration_days}, "
        f"holdout={summary.holdout_days}\n"
        f"  Operational rows: {summary.pipeline_observations} "
        f"(anomalies={summary.operational_anomalies})\n"
        f"  Business rows:    {summary.business_observations} "
        f"(anomalies={summary.business_anomalies})\n"
        f"  Total stored:     {summary.total_observations} (isolated from Phase 1 pipeline_runs)"
    )


@ml_app.command("history")
def show_history(
    source: str | None = typer.Option(None, "--source", help="Filter: SIMULATED or LIVE."),
    pipeline: str | None = typer.Option(None, "--pipeline", help="Filter by pipeline name."),
    kind: str | None = typer.Option(None, "--kind", help="Filter: PIPELINE or BUSINESS."),
    limit: int = typer.Option(20, "--limit", min=1, max=500, help="Rows to display."),
    project_root: Path | None = typer.Option(
        None, "--project-root", help="Optional TraceGuard project root path."
    ),
) -> None:
    """View stored telemetry observations in SQLite."""
    cfg = _load_or_exit(project_root)
    repo = AnomalyMetadataRepository(cfg.storage.metadata_db)
    src_filter = source.upper() if source else None
    kind_filter = kind.upper() if kind else None

    rows = repo.list_telemetry_observations(
        observation_kind=kind_filter,
        pipeline_name=pipeline,
        source_type=src_filter,
        ascending=False,
        limit=limit,
    )
    if not rows:
        console.print(
            "No telemetry observations found. Run 'traceguard ml generate-history' first."
        )
        return

    table = Table(title=f"Telemetry Observations (latest {len(rows)})", box=box.ASCII)
    table.add_column("Observation ID", no_wrap=True)
    table.add_column("Kind", no_wrap=True)
    table.add_column("Pipeline", no_wrap=True)
    table.add_column("Source", no_wrap=True)
    table.add_column("Date", no_wrap=True)
    table.add_column("Scenario", no_wrap=True)
    table.add_column("Read / Orders", justify="right")
    table.add_column("Duration / Rev", justify="right")

    for r in rows:
        if r["observation_kind"] == "BUSINESS":
            col_a = str(r.get("total_orders") or 0)
            col_b = f"${float(r.get('total_revenue') or 0.0):,.2f}"
        else:
            col_a = str(r.get("records_read") or 0)
            col_b = f"{float(r.get('execution_duration_seconds') or 0.0):.3f}s"
        table.add_row(
            r["observation_id"],
            r["observation_kind"],
            r.get("pipeline_name") or "-",
            r["source_type"],
            r["observation_date"],
            r["scenario_name"],
            col_a,
            col_b,
        )
    console.print(table)


@ml_app.command("train")
def train_models(
    source: str = typer.Option("SIMULATED", "--source", help="Training source: SIMULATED or LIVE."),
    project_root: Path | None = typer.Option(
        None, "--project-root", help="Optional TraceGuard project root path."
    ),
) -> None:
    """Train per-pipeline Isolation Forest models on normal-only training history."""
    cfg = _load_or_exit(project_root)
    cfg.storage.ensure_directories()
    repo = AnomalyMetadataRepository(cfg.storage.metadata_db)
    repo.save_anomaly_configuration(
        "default",
        cfg.anomaly_config.training.model_version_prefix,
        cfg.anomaly_config.model_dump(),
    )

    engine = IsolationForestEngine(cfg.anomaly_config, cfg.storage.models_dir)
    src_upper = source.upper()

    table = Table(title=f"TraceGuard ML Model Training Summary ({src_upper})", box=box.ASCII)
    table.add_column("Pipeline", no_wrap=True)
    table.add_column("Source", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Version", no_wrap=True)
    table.add_column("Train Obs", justify="right")
    table.add_column("Cal Obs", justify="right")
    table.add_column("Threshold", justify="right")
    table.add_column("Details", overflow="fold")

    for pipeline_name in cfg.pipelines_config.pipelines:
        rows = repo.list_telemetry_observations(
            observation_kind="PIPELINE",
            pipeline_name=pipeline_name,
            source_type=src_upper,
            ascending=True,
            limit=5000,
        )
        df = pd.DataFrame(rows)
        outcome = engine.train_pipeline_model(
            pipeline_name,
            df,
            repo,
            training_source_type=src_upper,
        )
        rec = outcome.model_record
        thresh = (
            f"{rec.calibration_threshold:.4f}"
            if rec.calibration_threshold is not None
            else "-"
        )
        table.add_row(
            pipeline_name,
            src_upper,
            outcome.status,
            rec.model_version,
            str(rec.training_observation_count),
            str(rec.calibration_observation_count),
            thresh,
            rec.status_message or "-",
        )
    console.print(table)


@ml_app.command("evaluate")
def evaluate_models(
    project_root: Path | None = typer.Option(
        None, "--project-root", help="Optional TraceGuard project root path."
    ),
) -> None:
    """Evaluate Isolation Forest, Statistical, Business, and Phase 1 Rule detectors."""
    cfg = _load_or_exit(project_root)
    service = AnomalyEvaluationService(cfg)
    evaluations = service.evaluate_all()

    if not evaluations:
        console.print(
            "No evaluation data available. Run 'traceguard ml generate-history' "
            "and 'traceguard ml train' first."
        )
        return

    table = Table(
        title="Model Evaluation Comparison (Synthetic Chronological Holdout)",
        box=box.ASCII,
    )
    table.add_column("Pipeline", no_wrap=True)
    table.add_column("Detector", no_wrap=True)
    table.add_column("Gov", no_wrap=True)
    table.add_column("CalStat", no_wrap=True)
    table.add_column("Train", justify="right")
    table.add_column("Cal", justify="right")
    table.add_column("Test", justify="right")
    table.add_column("Prec", justify="right")
    table.add_column("Recall", justify="right")
    table.add_column("F1", justify="right")
    table.add_column("CalFPR", justify="right")
    table.add_column("HoldFPR", justify="right")
    table.add_column("TgtFPR", justify="right")
    table.add_column("ROC-AUC", justify="right")

    for ev in evaluations:
        roc = f"{ev.roc_auc:.3f}" if ev.roc_auc is not None else "n/a"
        hold_fpr = (
            f"{ev.false_positive_rate:.3f}"
            if ev.false_positive_rate is not None
            else "n/a"
        )
        cal_fpr = (
            f"{ev.observed_calibration_fpr:.3f}"
            if ev.observed_calibration_fpr is not None
            else "n/a"
        )
        tgt_fpr = (
            f"{ev.target_false_positive_rate:.2f}"
            if ev.target_false_positive_rate is not None
            else "n/a"
        )
        table.add_row(
            ev.pipeline_name,
            ev.detector_name,
            ev.detector_operational_status,
            ev.calibration_status,
            str(ev.training_observation_count),
            str(ev.calibration_observation_count),
            str(ev.total_test_observations),
            f"{ev.precision_score or 0.0:.3f}",
            f"{ev.recall_score or 0.0:.3f}",
            f"{ev.f1_score or 0.0:.3f}",
            cal_fpr,
            hold_fpr,
            tgt_fpr,
            roc,
        )
    console.print(table)


@ml_app.command("detect")
def detect_anomalies(
    source: str = typer.Option(
        "simulated", "--source", help="Source telemetry to score: simulated or live."
    ),
    project_root: Path | None = typer.Option(
        None, "--project-root", help="Optional TraceGuard project root path."
    ),
) -> None:
    """Run source-isolated anomaly detection on simulated holdout or live executions."""
    cfg = _load_or_exit(project_root)
    service = AnomalyScoringService(cfg)
    try:
        batch = service.detect_with_status(source=source)
    except ValueError as exc:
        console.print(f"[red]Invalid option:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    if batch.readiness:
        ready_table = Table(title="Live Baseline Readiness", box=box.ASCII)
        ready_table.add_column("Stream", no_wrap=True)
        ready_table.add_column("Available", justify="right")
        ready_table.add_column("Minimum", justify="right")
        ready_table.add_column("Status", no_wrap=True)
        ready_table.add_column("Details", overflow="fold")
        for r in batch.readiness:
            ready_table.add_row(
                r.pipeline_name,
                str(r.available_observations),
                str(r.minimum_required),
                r.status,
                r.message,
            )
        console.print(ready_table)

    anomalies = batch.anomalies
    scored_count = sum(1 for s in batch.scores if s.detector_status == "SCORED")
    console.print(
        f"Scored {scored_count} observation-detector pairs (source={source.upper()}). "
        f"Detected {len(anomalies)} anomalies."
    )

    if not anomalies:
        return

    table = Table(title=f"Detected Anomalies ({source.upper()})", box=box.ASCII)
    table.add_column("Anomaly ID", no_wrap=True)
    table.add_column("Pipeline", no_wrap=True)
    table.add_column("Detector", no_wrap=True)
    table.add_column("Gov", no_wrap=True)
    table.add_column("Type", no_wrap=True)
    table.add_column("Severity", no_wrap=True)
    table.add_column("Score", justify="right")
    table.add_column("Exec Prov", no_wrap=True)
    table.add_column("Biz Prov", no_wrap=True)
    table.add_column("Incident", no_wrap=True)

    for a in anomalies[:30]:
        table.add_row(
            a.anomaly_id,
            a.pipeline_name or "-",
            a.detector_name,
            a.detector_operational_status,
            a.anomaly_type,
            a.severity,
            f"{a.anomaly_score:.3f}",
            a.execution_provenance,
            a.business_data_provenance,
            a.incident_id or "-",
        )
    console.print(table)


@ml_app.command("results")
def show_results(
    source: str | None = typer.Option(None, "--source", help="Filter: SIMULATED or LIVE."),
    all_scores: bool = typer.Option(
        False, "--all", help="Include normal (non-anomaly) scoring records."
    ),
    limit: int = typer.Option(25, "--limit", min=1, max=500, help="Maximum rows to display."),
    project_root: Path | None = typer.Option(
        None, "--project-root", help="Optional TraceGuard project root path."
    ),
) -> None:
    """View latest persisted ML anomaly detection results."""
    cfg = _load_or_exit(project_root)
    repo = AnomalyMetadataRepository(cfg.storage.metadata_db)
    rows = repo.list_anomaly_scores(
        source_type=source.upper() if source else None,
        anomalies_only=not all_scores,
        limit=limit,
    )
    if not rows:
        console.print("No anomaly results found. Run 'traceguard ml detect' first.")
        return

    table = Table(title=f"Latest Anomaly Results ({len(rows)})", box=box.ASCII)
    table.add_column("Anomaly ID", no_wrap=True)
    table.add_column("Source", no_wrap=True)
    table.add_column("Exec Prov", no_wrap=True)
    table.add_column("Biz Prov", no_wrap=True)
    table.add_column("Pipeline", no_wrap=True)
    table.add_column("Detector", no_wrap=True)
    table.add_column("Gov", no_wrap=True)
    table.add_column("Type", no_wrap=True)
    table.add_column("Severity", no_wrap=True)
    table.add_column("Score", justify="right")
    table.add_column("Observed At", no_wrap=True)

    for r in rows:
        table.add_row(
            r["anomaly_id"],
            r["source_type"],
            r.get("execution_provenance") or "-",
            r.get("business_data_provenance") or "-",
            r.get("pipeline_name") or "-",
            r["detector_name"],
            r.get("detector_operational_status") or "-",
            r["anomaly_type"],
            r["severity"],
            f"{float(r['anomaly_score']):.3f}",
            str(r.get("observation_timestamp") or r["detection_timestamp"])[:19],
        )
    console.print(table)


@ml_app.command("models")
def show_models(
    project_root: Path | None = typer.Option(
        None, "--project-root", help="Optional TraceGuard project root path."
    ),
) -> None:
    """View registered ML anomaly detection models."""
    cfg = _load_or_exit(project_root)
    repo = AnomalyMetadataRepository(cfg.storage.metadata_db)
    rows = repo.list_anomaly_models(limit=50)
    if not rows:
        console.print("No models recorded yet. Run 'traceguard ml train' first.")
        return

    table = Table(title="TraceGuard Anomaly Detection Models", box=box.ASCII)
    table.add_column("Pipeline", no_wrap=True)
    table.add_column("Source", no_wrap=True)
    table.add_column("Algorithm", no_wrap=True)
    table.add_column("Exec Prov")
    table.add_column("Biz Prov")
    table.add_column("Version")
    table.add_column("Status", no_wrap=True)
    table.add_column("CalStat")
    table.add_column("Active", no_wrap=True)
    table.add_column("Train", justify="right")
    table.add_column("Cal", justify="right")
    table.add_column("CalFPR", justify="right")
    table.add_column("Threshold", justify="right")
    table.add_column("Trained At (UTC)", no_wrap=True)

    for r in rows:
        thresh = (
            f"{float(r['calibration_threshold']):.4f}"
            if r.get("calibration_threshold") is not None
            else "-"
        )
        cal_fpr = (
            f"{float(r['observed_calibration_fpr']):.3f}"
            if r.get("observed_calibration_fpr") is not None
            else "-"
        )
        table.add_row(
            r["pipeline_name"],
            r["training_source_type"],
            r["algorithm"],
            r.get("execution_provenance") or "-",
            r.get("business_data_provenance") or "-",
            r["model_version"],
            r["status"],
            r.get("calibration_status") or "-",
            "YES" if r["is_active"] == 1 else "NO",
            str(r["training_observation_count"]),
            str(r.get("calibration_observation_count", 0)),
            cal_fpr,
            thresh,
            str(r["training_timestamp"])[:19],
        )
    console.print(table)


@ml_app.command("report")
def evaluation_report(
    output: Path | None = typer.Option(
        None, "--output", help="Optional path to save the Markdown report."
    ),
    project_root: Path | None = typer.Option(
        None, "--project-root", help="Optional TraceGuard project root path."
    ),
) -> None:
    """Generate a Markdown evaluation summary from persisted evaluation metrics."""
    cfg = _load_or_exit(project_root)
    repo = AnomalyMetadataRepository(cfg.storage.metadata_db)
    rows = repo.list_anomaly_evaluations(limit=50)
    md = summarize_evaluations_markdown(rows)
    if output is not None:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(md, encoding="utf-8")
        console.print(f"Saved evaluation report to {output}")
    else:
        console.print(md)
