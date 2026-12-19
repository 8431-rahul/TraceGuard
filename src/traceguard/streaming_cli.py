"""Typer CLI command group ``traceguard streaming`` for Phase 6 Kafka event processing."""

from __future__ import annotations

from pathlib import Path

import typer
from rich import box
from rich.console import Console
from rich.table import Table

from traceguard.config.loader import ConfigurationError, load_config
from traceguard.streaming.service import StreamingService

streaming_app = typer.Typer(
    name="streaming",
    help="Real-Time Data Streaming, Kafka KRaft Event Processing, & Archival (Phase 6).",
    no_args_is_help=True,
    add_completion=False,
)
broker_app = typer.Typer(
    name="broker",
    help="Manage optional local single-node Apache Kafka KRaft Docker container.",
    no_args_is_help=True,
    add_completion=False,
)
topics_app = typer.Typer(
    name="topics",
    help="Initialize & inspect local TraceGuard Kafka topics.",
    no_args_is_help=True,
    add_completion=False,
)
streaming_app.add_typer(broker_app, name="broker")
streaming_app.add_typer(topics_app, name="topics")
console = Console(width=155)


def _svc_or_exit(project_root: Path | None) -> StreamingService:
    try:
        cfg = load_config(project_root)
    except ConfigurationError as exc:
        console.print(f"[red]Configuration error:[/red] {exc}")
        raise typer.Exit(code=1) from exc
    return StreamingService(cfg)


@broker_app.command("start")
def broker_start(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Start optional single-node Kafka KRaft container using docker-compose.kafka.yml."""
    svc = _svc_or_exit(project_root)
    ok, msg = svc.start_broker()
    if ok:
        console.print(f"[green]OK:[/green] {msg}")
    else:
        console.print(f"[yellow]Broker start unavailable:[/yellow] {msg}")
        raise typer.Exit(code=1)


@broker_app.command("stop")
def broker_stop(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Stop optional local Kafka KRaft container cleanly."""
    svc = _svc_or_exit(project_root)
    ok, msg = svc.stop_broker()
    if ok:
        console.print(f"[green]OK:[/green] {msg}")
    else:
        console.print(f"[yellow]Broker stop notice:[/yellow] {msg}")
        raise typer.Exit(code=1)


@broker_app.command("status")
def broker_status(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Check localhost Kafka KRaft availability, cluster ID, & topic/consumer status."""
    svc = _svc_or_exit(project_root)
    st = svc.broker_status()
    console.print(f"Connection State: [bold]{st.connection_state}[/bold]")
    console.print(f"Bootstrap Servers: {st.bootstrap_servers}")
    if st.cluster_id:
        console.print(f"Cluster ID: {st.cluster_id}")
    console.print(f"Details: {st.message}")
    if st.topics:
        table = Table(title="Active Kafka Topics", box=box.ASCII)
        table.add_column("Topic")
        table.add_column("Partitions", justify="right")
        table.add_column("Error")
        for t in st.topics:
            table.add_row(str(t["topic"]), str(t["partitions"]), str(t.get("error") or "-"))
        console.print(table)


@topics_app.command("init")
def topics_init(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Create configured TraceGuard Kafka topics cleanly."""
    svc = _svc_or_exit(project_root)
    try:
        rows = svc.init_topics()
    except ConnectionError as exc:
        console.print(f"[yellow]Broker offline:[/yellow] {exc}")
        raise typer.Exit(code=1) from exc
    table = Table(title="Kafka Topic Initialization", box=box.ASCII)
    table.add_column("Topic")
    table.add_column("Status")
    table.add_column("Partitions")
    for r in rows:
        table.add_row(r["topic"], r["status"], str(r.get("partitions", "-")))
    console.print(table)


@topics_app.command("list")
def topics_list(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """List configured or live TraceGuard Kafka topics & partition keys."""
    svc = _svc_or_exit(project_root)
    rows = svc.list_topics()
    table = Table(title="TraceGuard Streaming Topics", box=box.ASCII)
    table.add_column("Topic")
    table.add_column("Partitions", justify="right")
    table.add_column("Partition Key")
    table.add_column("Status")
    for r in rows:
        table.add_row(
            str(r["topic"]),
            str(r["partitions"]),
            str(r["partition_key"]),
            str(r["status"]),
        )
    console.print(table)


@streaming_app.command("dispatch")
def dispatch_outbox(
    batch_size: int = typer.Option(50, "--batch-size", min=1, help="Max pending rows to publish."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Dispatch PENDING/FAILED SQLite transactional outbox events to Kafka."""
    svc = _svc_or_exit(project_root)
    res = svc.dispatch_outbox(batch_size=batch_size)
    console.print(
        f"Outbox Dispatch: broker_available={res.broker_available} "
        f"attempted={res.attempted} published={res.published} "
        f"failed={res.failed} retried={res.retried} avg_ms={res.avg_publish_latency_ms}"
    )
    if res.last_error:
        console.print(f"[yellow]Note:[/yellow] {res.last_error}")


@streaming_app.command("consume")
def consume_events(
    group: str = typer.Option(
        "traceguard-observability",
        "--group",
        help="Kafka consumer group ID.",
    ),
    max_messages: int = typer.Option(
        200, "--max-messages", min=1, help="Bounded messages per batch."
    ),
    timeout_seconds: float = typer.Option(
        5.0, "--timeout", min=0.5, help="Maximum polling time in seconds."
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Consume events idempotently with manual offset commits & DLQ handling."""
    svc = _svc_or_exit(project_root)
    res = svc.consume_events(
        group_id=group,
        max_messages=max_messages,
        timeout_seconds=timeout_seconds,
    )
    console.print(
        f"Consumer [{res.consumer_group}] status={res.status}: "
        f"polled={res.polled_count} processed={res.processed_count} "
        f"duplicates={res.duplicate_count} dlq={res.dlq_routed_count} "
        f"failed={res.failed_count} avg_latency_ms={res.avg_latency_ms} "
        f"throughput={res.throughput_events_per_sec}/s"
    )
    if res.message:
        console.print(f"Details: {res.message}")


@streaming_app.command("simulate")
def simulate_stream(
    events: int = typer.Option(50, "--events", min=5, max=2000, help="Events to simulate."),
    rate: int = typer.Option(50, "--rate", min=1, max=500, help="Target simulation rate/sec."),
    seed: int = typer.Option(42, "--seed", help="Deterministic simulation seed."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Simulate realistic operational event streams (works cleanly offline or via Kafka)."""
    svc = _svc_or_exit(project_root)
    res = svc.simulate(event_count=events, rate_per_second=rate, seed=seed)
    console.print(
        f"Streaming Simulation ({res['transport_mode']}): "
        f"generated={res['events_generated']} unique_consumed={res['events_consumed_unique']} "
        f"duplicates_suppressed={res['duplicates_suppressed']} dlq_routed={res['dlq_routed']} "
        f"archived={res['archived_count']}"
    )
    console.print(
        f"Provenance: execution={res['execution_provenance']} | "
        f"business={res['business_data_provenance']}"
    )


@streaming_app.command("metrics")
def show_metrics(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Display streaming health summary, tumbling window counts, & consumer stats."""
    svc = _svc_or_exit(project_root)
    snap = svc.dashboard_snapshot()
    ob = snap["outbox_summary"]
    console.print(
        f"Broker: {snap['broker_status']['connection_state']} | "
        f"Outbox Total={ob['total']} PENDING={ob['pending']} PUBLISHED={ob['published']} "
        f"FAILED={ob['failed']} | DLQ={snap['dlq_count']} | "
        f"AvgLatency={snap['avg_latency_ms']} ms"
    )
    w_rows = snap["windows_1m"]
    if w_rows:
        table = Table(title="Recent 1-Minute Event-Time Tumbling Windows", box=box.ASCII)
        table.add_column("Pipeline")
        table.add_column("Window Start (UTC)")
        table.add_column("Events", justify="right")
        table.add_column("P.Fail", justify="right")
        table.add_column("Q.Fail", justify="right")
        table.add_column("Anom", justify="right")
        table.add_column("Dup", justify="right")
        table.add_column("DLQ", justify="right")
        table.add_column("AvgLat(ms)", justify="right")
        for w in w_rows[:15]:
            table.add_row(
                str(w["pipeline_name"]),
                str(w["window_start_utc"])[:19],
                str(w["total_events"]),
                str(w["pipeline_failed_count"]),
                str(w["quality_failed_count"]),
                str(w["anomaly_count"]),
                str(w["duplicate_count"]),
                str(w["dlq_count"]),
                str(w["avg_latency_ms"]),
            )
        console.print(table)


@streaming_app.command("outbox")
def show_outbox(
    limit: int = typer.Option(30, "--limit", min=1, max=200, help="Rows to display."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect transactional SQLite outbox rows and statuses."""
    svc = _svc_or_exit(project_root)
    rows = svc.repo.list_outbox(limit=limit)
    summary = svc.repo.get_outbox_summary()
    console.print(
        f"Outbox Summary: total={summary['total']} pending={summary['pending']} "
        f"published={summary['published']} failed={summary['failed']} "
        f"retries={summary['total_retries']}"
    )
    if rows:
        table = Table(title="Transactional Outbox", box=box.ASCII)
        table.add_column("Outbox ID")
        table.add_column("Event Type")
        table.add_column("Topic")
        table.add_column("Status")
        table.add_column("Attempts", justify="right")
        table.add_column("Last Error")
        for r in rows:
            table.add_row(
                str(r["outbox_id"]),
                str(r["event_type"]),
                str(r["topic"]),
                str(r["event_status"]),
                str(r["attempt_count"]),
                str(r.get("last_error") or "-")[:50],
            )
        console.print(table)


@streaming_app.command("dlq")
def show_or_replay_dlq(
    limit: int = typer.Option(30, "--limit", min=1, max=200, help="Entries to show."),
    replay_id: str | None = typer.Option(
        None,
        "--replay",
        help="Validate and re-enqueue a DLQ entry ID (blocks permanent invalid records).",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect dead-letter queue entries or safely replay validated payloads."""
    svc = _svc_or_exit(project_root)
    if replay_id:
        try:
            ob_id = svc.replay_dlq_entry(replay_id)
            console.print(f"[green]Re-enqueued DLQ '{replay_id}' -> outbox {ob_id}[/green]")
            return
        except Exception as exc:
            console.print(f"[red]DLQ replay blocked:[/red] {exc}")
            raise typer.Exit(code=1) from exc

    rows = svc.repo.list_dlq_entries(limit=limit)
    if not rows:
        console.print("No dead-letter entries recorded.")
        return
    table = Table(title="Streaming Dead-Letter Queue (DLQ)", box=box.ASCII)
    table.add_column("DLQ ID")
    table.add_column("Event ID")
    table.add_column("Original Topic")
    table.add_column("Attempts", justify="right")
    table.add_column("Failure Reason")
    for r in rows:
        table.add_row(
            str(r["dlq_id"]),
            str(r.get("event_id") or "-"),
            str(r["original_topic"]),
            str(r["attempt_count"]),
            str(r["failure_reason"])[:70],
        )
    console.print(table)


@streaming_app.command("archive")
def archive_events(
    max_records: int = typer.Option(
        500, "--max-records", min=1, help="Max unarchived events to write per batch."
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Archive consumed operational events into partitioned Parquet files."""
    svc = _svc_or_exit(project_root)
    res = svc.archive_events(max_records=max_records)
    stats = svc.archive_service.get_archive_stats()
    console.print(
        f"Archive Run: status={res['status']} newly_archived={res['archived_count']} "
        f"batches_written={res['batches_written']}"
    )
    console.print(
        f"Total Archive Inventory: files={stats['total_files']} "
        f"records={stats['total_archived_records']} size_kb={stats['total_size_kb']}"
    )
