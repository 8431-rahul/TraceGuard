"""Typer CLI command group ``traceguard ai`` for Phase 4 local AI incident investigation."""

from __future__ import annotations

from pathlib import Path

import typer
from rich import box
from rich.console import Console
from rich.table import Table

from traceguard.ai.evaluation import compare_installed_local_models, evaluate_rag_suite
from traceguard.ai.investigator import IncidentInvestigator
from traceguard.ai.ollama_client import OllamaClient, OllamaServiceError
from traceguard.config.loader import ConfigurationError, load_config
from traceguard.metadata.ai_repository import AIMetadataRepository

ai_app = typer.Typer(
    name="ai",
    help="AI-Powered Incident Investigation & Local RAG commands (Phase 4, Read-Only).",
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


@ai_app.command("status")
def ai_status(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Check local Ollama availability and configured LLM/embedding model readiness."""
    cfg = _load_or_exit(project_root)
    client = OllamaClient(cfg.ai_config.ollama)
    status = client.check_status()
    console.print(f"Ollama URL: {status.base_url}")
    console.print(f"Available:  {'YES' if status.available else 'NO'}")
    console.print(
        f"LLM Model:  {status.configured_llm_model} "
        f"({'INSTALLED' if status.llm_installed else 'MISSING'})"
    )
    console.print(
        f"Embed Model:{status.configured_embedding_model} "
        f"({'INSTALLED' if status.embedding_installed else 'MISSING'})"
    )
    console.print(f"Status:     {status.status_message}")
    if status.manual_install_hint:
        console.print(f"\n[yellow]{status.manual_install_hint}[/yellow]")


@ai_app.command("models")
def ai_models(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """List configured AI models and locally installed Ollama models."""
    cfg = _load_or_exit(project_root)
    client = OllamaClient(cfg.ai_config.ollama)
    status = client.check_status()

    table = Table(title="TraceGuard Local AI Model Configuration", box=box.ASCII)
    table.add_column("Role", no_wrap=True)
    table.add_column("Configured Model", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Limits / Settings")
    table.add_row(
        "LLM (Chat)",
        cfg.ai_config.ollama.llm_model,
        "INSTALLED" if status.llm_installed else "NOT INSTALLED / OFFLINE",
        f"ctx={cfg.ai_config.ollama.max_context_tokens}, "
        f"max_out={cfg.ai_config.ollama.max_output_tokens}, "
        f"temp={cfg.ai_config.ollama.temperature}",
    )
    table.add_row(
        "Embeddings",
        cfg.ai_config.ollama.embedding_model,
        "INSTALLED" if status.embedding_installed else "NOT INSTALLED / OFFLINE",
        f"max_chars={cfg.ai_config.ollama.max_embedding_input_chars}, "
        f"concurrency={cfg.ai_config.ollama.max_concurrency}",
    )
    console.print(table)
    if status.installed_models:
        console.print(f"Installed Ollama models: {', '.join(status.installed_models)}")
    elif status.manual_install_hint:
        console.print(f"[yellow]{status.manual_install_hint}[/yellow]")


@ai_app.command("index")
def index_evidence(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Incrementally index operational metadata, logs, configs, and docs into SQLite."""
    cfg = _load_or_exit(project_root)
    inv = IncidentInvestigator(cfg)
    try:
        summary = inv.index_workspace(force_reindex=False)
    except OllamaServiceError as exc:
        console.print(f"[red]AI service unavailable:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    console.print(
        f"Indexing complete ({summary.operation_id}): scanned={summary.documents_scanned}, "
        f"indexed={summary.documents_indexed}, skipped_unchanged={summary.documents_skipped}, "
        f"chunks_written={summary.chunks_written}, fts5={summary.fts5_enabled}, "
        f"model={summary.embedding_model}."
    )


@ai_app.command("reindex")
def reindex_evidence(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Rebuild the entire local RAG index from scratch."""
    cfg = _load_or_exit(project_root)
    inv = IncidentInvestigator(cfg)
    try:
        summary = inv.index_workspace(force_reindex=True)
    except OllamaServiceError as exc:
        console.print(f"[red]AI service unavailable:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    console.print(
        f"Full reindex complete ({summary.operation_id}): scanned={summary.documents_scanned}, "
        f"indexed={summary.documents_indexed}, chunks_written={summary.chunks_written}, "
        f"fts5={summary.fts5_enabled}."
    )


@ai_app.command("index-status")
def show_index_status(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect RAG index counts, FTS5 readiness, and recent indexing operations."""
    cfg = _load_or_exit(project_root)
    repo = AIMetadataRepository(cfg.storage.metadata_db)
    summary = repo.get_index_summary()
    console.print(
        f"Indexed Documents: {summary['indexed_documents']} | "
        f"Superseded: {summary['superseded_documents']} | "
        f"Total Chunks: {summary['total_chunks']} | "
        f"SQLite FTS5: {'ENABLED' if summary['fts5_enabled'] else 'FALLBACK_LEXICAL'}"
    )
    if summary["documents_by_type"]:
        for dtype, cnt in sorted(summary["documents_by_type"].items()):
            console.print(f"  - {dtype}: {cnt}")
    last_op = summary["last_index_operation"]
    if last_op:
        console.print(
            f"Last Operation: {last_op['operation_id']} ({last_op['operation_type']}) at "
            f"{str(last_op['created_timestamp'])[:19]} -> indexed={last_op['documents_indexed']}, "
            f"skipped={last_op['documents_skipped']}, chunks={last_op['chunks_written']}"
        )


@ai_app.command("investigate")
def investigate_incident(
    incident: str = typer.Option(..., "--incident", help="Incident ID (e.g. inc-5d8ca51dcb)."),
    question: str = typer.Option(
        "Why did this pipeline fail, what is the likely root cause, "
        "what is the downstream impact, and what should an engineer check next?",
        "--question",
        help="Read-only investigation question.",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Investigate an existing incident using local Hybrid RAG + Ollama Qwen3."""
    cfg = _load_or_exit(project_root)
    inv = IncidentInvestigator(cfg)
    try:
        outcome = inv.investigate(incident, question=question)
    except ValueError as exc:
        console.print(f"[red]Incident lookup error:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    if outcome.investigation_status != "COMPLETED" or outcome.report is None:
        console.print(
            f"[red]Investigation {outcome.investigation_id} "
            f"status={outcome.investigation_status}:[/red] {outcome.error_message}"
        )
        raise typer.Exit(code=1)

    rep = outcome.report
    ver = outcome.verification
    console.print(
        f"[bold]Investigation {outcome.investigation_id}[/bold] | "
        f"Incident={rep.incident_id} | Model={outcome.model_name} | "
        f"Duration={outcome.execution_duration:.2f}s | "
        f"Verification={ver.validation_status if ver else '-'}"
    )
    console.print(f"\n[bold]Summary:[/bold] {rep.investigation_summary}")
    if rep.confirmed_facts:
        console.print("\n[bold]Confirmed Facts:[/bold]")
        for f in rep.confirmed_facts:
            console.print(f"  - {f.claim} [{', '.join(f.evidence_ids)}]")
    if rep.root_cause_hypotheses:
        console.print("\n[bold]Root Cause Hypotheses:[/bold]")
        for h in rep.root_cause_hypotheses:
            console.print(
                f"  - ({h.confidence.value}) {h.hypothesis} "
                f"[support={', '.join(h.supporting_evidence) or '-'}]"
            )
    if rep.downstream_impact:
        console.print("\n[bold]Downstream Impact:[/bold]")
        for d in rep.downstream_impact:
            console.print(
                f"  - {d.asset_id}: {d.impact_classification} ({d.operational_status}) "
                f"— {d.details}"
            )
    if rep.recommended_checks:
        console.print("\n[bold]Recommended Read-Only Checks:[/bold]")
        for rc in rep.recommended_checks:
            console.print(f"  - {rc.action} ({rc.rationale})")
    if rep.unknowns:
        console.print("\n[bold]Unknowns:[/bold]")
        for u in rep.unknowns:
            console.print(f"  - {u}")
    console.print(f"\nEvidence References: {', '.join(rep.evidence_references)}")
    if outcome.performance is not None:
        pf = outcome.performance
        console.print(
            f"Performance: total={pf.total_investigation_ms:.0f}ms | "
            f"llm={pf.llm_generation_ms:.0f}ms | bottleneck={pf.bottleneck_stage} | "
            f"prompt_toks~{pf.prompt_token_estimate} | "
            f"gen_toks={pf.generated_token_count or '-'} | "
            f"tok/s={pf.tokens_per_second or '-'} | "
            f"ctx_util={pf.context_utilization_pct}% | "
            f"emb_cache_hits={pf.embedding_cache_hits}"
        )
    if ver and ver.warnings:
        console.print("\n[yellow]Verification Warnings:[/yellow]")
        for w in ver.warnings:
            console.print(f"  - {w}")


@ai_app.command("history")
def investigation_history(
    incident: str | None = typer.Option(None, "--incident", help="Optional incident ID filter."),
    limit: int = typer.Option(20, "--limit", min=1, max=200),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """View historical AI investigations stored in SQLite."""
    cfg = _load_or_exit(project_root)
    repo = AIMetadataRepository(cfg.storage.metadata_db)
    rows = repo.list_investigations(incident_id=incident, limit=limit)
    if not rows:
        console.print("No AI investigations recorded yet.")
        return

    table = Table(title=f"AI Investigation History ({len(rows)})", box=box.ASCII)
    table.add_column("Investigation ID", no_wrap=True)
    table.add_column("Incident ID", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Validation", no_wrap=True)
    table.add_column("Model", no_wrap=True)
    table.add_column("Dur (s)", justify="right")
    table.add_column("Created (UTC)", no_wrap=True)
    table.add_column("Question")
    for r in rows:
        q = str(r["user_question"])
        table.add_row(
            r["investigation_id"],
            r["incident_id"],
            r["investigation_status"],
            r.get("validation_status") or "-",
            r["model_name"],
            f"{float(r['execution_duration']):.2f}",
            str(r["created_timestamp"])[:19],
            q[:60] + ("..." if len(q) > 60 else ""),
        )
    console.print(table)


@ai_app.command("inspect")
def inspect_investigation(
    investigation: str = typer.Option(..., "--investigation", help="Investigation ID."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect a saved AI investigation report and its cited retrieval hits."""
    cfg = _load_or_exit(project_root)
    repo = AIMetadataRepository(cfg.storage.metadata_db)
    rec = repo.get_investigation(investigation)
    if rec is None:
        console.print(f"[red]Investigation not found:[/red] {investigation}")
        raise typer.Exit(code=1)

    console.print(
        f"[bold]{rec['investigation_id']}[/bold] | Incident={rec['incident_id']} | "
        f"Status={rec['investigation_status']} | Validation={rec.get('validation_status')} | "
        f"Model={rec['model_name']} | Duration={rec['execution_duration']:.2f}s"
    )
    if rec.get("structured_response"):
        console.print(f"\nSummary: {rec['structured_response'].get('investigation_summary')}")
    if rec.get("evidence_rows"):
        table = Table(title="Retrieved Evidence Used", box=box.ASCII)
        table.add_column("Rank", justify="right")
        table.add_column("Evidence ID", no_wrap=True)
        table.add_column("Type", no_wrap=True)
        table.add_column("Source")
        table.add_column("RRF", justify="right")
        table.add_column("Reason")
        for er in rec["evidence_rows"]:
            table.add_row(
                str(er["retrieval_rank"]),
                er["evidence_id"],
                er["evidence_type"],
                er["source_reference"],
                f"{float(er['rrf_score'] or 0.0):.4f}",
                er["inclusion_reason"],
            )
        console.print(table)
    if rec.get("performance_metrics"):
        pm = rec["performance_metrics"]
        ptable = Table(title="Stage Performance Breakdown", box=box.ASCII)
        ptable.add_column("Stage / Metric")
        ptable.add_column("Value", justify="right")
        for label, key, unit in [
            ("Evidence Collection", "evidence_collection_ms", "ms"),
            ("Document Processing", "document_processing_ms", "ms"),
            ("Embedding Generation", "embedding_generation_ms", "ms"),
            ("Keyword Retrieval (FTS5)", "keyword_retrieval_ms", "ms"),
            ("Vector Retrieval", "vector_retrieval_ms", "ms"),
            ("Ranking", "ranking_ms", "ms"),
            ("Context Construction", "context_construction_ms", "ms"),
            ("LLM Generation", "llm_generation_ms", "ms"),
            ("Response Validation", "response_validation_ms", "ms"),
            ("Total Investigation", "total_investigation_ms", "ms"),
        ]:
            ptable.add_row(label, f"{float(pm.get(key) or 0.0):.2f} {unit}")
        ptable.add_row("Bottleneck Stage", str(pm.get("bottleneck_stage") or "-"))
        ptable.add_row("Prompt Token Estimate", str(pm.get("prompt_token_estimate") or 0))
        ptable.add_row("Generated Tokens", str(pm.get("generated_token_count") or "-"))
        ptable.add_row("Tokens / Second", str(pm.get("tokens_per_second") or "-"))
        ptable.add_row("Context Utilization", f"{pm.get('context_utilization_pct', 0)}%")
        ptable.add_row("Embedding Cache Hits", str(pm.get("embedding_cache_hits") or 0))
        console.print(ptable)


@ai_app.command("evaluate")
def run_rag_evaluation(
    live: bool = typer.Option(
        False, "--live", help="Run optional live local Ollama evaluation (3+ scenarios)."
    ),
    scenarios: str | None = typer.Option(
        None,
        "--scenarios",
        help="Optional comma-separated scenario names (e.g. duplicate_burst,schema_drift).",
    ),
    persist: bool = typer.Option(
        True,
        "--persist/--no-persist",
        help="Persist evaluation summary to workspace SQLite for Section H dashboard.",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Run reproducible offline or optional live local Ollama RAG evaluation."""
    sc_list = [s.strip() for s in scenarios.split(",") if s.strip()] if scenarios else None
    try:
        summary = evaluate_rag_suite(
            use_live_ollama=live,
            project_root=project_root,
            scenario_filter=sc_list,
            persist_summary=persist,
        )
    except OllamaServiceError as exc:
        console.print(f"[red]AI service unavailable for live evaluation:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    console.print(
        f"RAG Evaluation ({summary.mode}) | Model={summary.model_name} | "
        f"Scenarios={summary.scenario_count} | Avg Recall@K={summary.avg_recall_at_k:.3f} | "
        f"Avg Precision@K={summary.avg_precision_at_k:.3f} | "
        f"Incident Filter Acc={summary.incident_filtering_accuracy:.3f} | "
        f"Schema Valid={summary.schema_validity_rate:.3f} | "
        f"Citation Valid={summary.avg_citation_validity_rate:.3f} | "
        f"Unsupported Claim Rate={summary.avg_unsupported_claim_rate:.3f} | "
        f"Avg Dur={summary.avg_duration_seconds:.2f}s"
    )
    table = Table(title="RAG Scenario Evaluation Breakdown", box=box.ASCII)
    table.add_column("Scenario", no_wrap=True)
    table.add_column("Pipeline", no_wrap=True)
    table.add_column("Recall@K", justify="right")
    table.add_column("Prec@K", justify="right")
    table.add_column("Rel/Irrel", justify="right")
    table.add_column("FilterOK", no_wrap=True)
    table.add_column("Citation", justify="right")
    table.add_column("SchemaOK", no_wrap=True)
    table.add_column("Dur (s)", justify="right")
    table.add_column("Bottleneck")
    for sc in summary.scenarios:
        table.add_row(
            sc.scenario_name,
            sc.pipeline_name,
            f"{sc.recall_at_k:.3f}",
            f"{sc.precision_at_k:.3f}",
            f"{sc.relevant_retrieved}/{sc.irrelevant_retrieved}",
            "YES" if sc.incident_filter_correct else "NO",
            f"{sc.citation_validity_rate:.3f}",
            "YES" if sc.schema_valid else "NO",
            f"{sc.duration_seconds:.2f}",
            sc.bottleneck_stage,
        )
    console.print(table)


@ai_app.command("compare-models")
def compare_local_models(
    incident: str = typer.Option(..., "--incident", help="Incident ID to benchmark."),
    models: str | None = typer.Option(
        None, "--models", help="Comma-separated already-installed Ollama model names."
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Compare already-installed local Ollama models on one incident without downloading."""
    model_list = [m.strip() for m in models.split(",") if m.strip()] if models else None
    try:
        rows = compare_installed_local_models(
            incident, models=model_list, project_root=project_root
        )
    except OllamaServiceError as exc:
        console.print(f"[red]AI service unavailable:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    table = Table(title=f"Installed Local Model Comparison ({incident})", box=box.ASCII)
    table.add_column("Model", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Validation", no_wrap=True)
    table.add_column("Dur (s)", justify="right")
    table.add_column("Prompt Toks", justify="right")
    table.add_column("Gen Toks", justify="right")
    table.add_column("Tok/s", justify="right")
    table.add_column("Bottleneck")
    for r in rows:
        table.add_row(
            str(r["model_name"]),
            str(r["status"]),
            str(r["validation_status"]),
            f"{float(r['duration_seconds']):.2f}",
            str(r["prompt_token_estimate"]),
            str(r["generated_token_count"] or "-"),
            str(r["tokens_per_second"] or "-"),
            str(r["bottleneck_stage"]),
        )
    console.print(table)
