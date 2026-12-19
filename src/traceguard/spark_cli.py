"""Typer CLI command group ``traceguard spark`` for Phase 7A Spark & Iceberg Lakehouse."""

from __future__ import annotations

import json
from pathlib import Path

import typer
from rich import box
from rich.console import Console
from rich.table import Table

from traceguard.config.loader import ConfigurationError, load_config
from traceguard.spark_engine.service import SparkLakehouseService
from traceguard.spark_engine.session import SparkEnvironmentError
from traceguard.spark_engine.streaming_service import SparkStreamingService

spark_app = typer.Typer(
    name="spark",
    help=(
        "Apache Spark 4.1.4 & Apache Iceberg 1.12.0 Lakehouse, Benchmarks & "
        "Structured Streaming (Phases 7A-7B)."
    ),
    no_args_is_help=True,
    add_completion=False,
)
spark_streaming_app = typer.Typer(
    name="streaming",
    help="Kafka -> Spark Structured Streaming -> Iceberg Lakehouse (Phase 7B).",
    no_args_is_help=True,
    add_completion=False,
)
spark_app.add_typer(spark_streaming_app, name="streaming")
console = Console(width=155)


def _svc_or_exit(project_root: Path | None) -> SparkLakehouseService:
    try:
        cfg = load_config(project_root)
    except ConfigurationError as exc:
        console.print(f"[red]Configuration error:[/red] {exc}")
        raise typer.Exit(code=1) from exc
    return SparkLakehouseService(cfg)


@spark_app.command("status")
def status(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect Java, PySpark, Iceberg JARs, BareLocalFileSystem, & recorded counts."""
    svc = _svc_or_exit(project_root)
    st = svc.status()

    table = Table(title="TraceGuard Spark & Iceberg Runtime Status", box=box.ASCII)
    table.add_column("Check")
    table.add_column("Status / Value")
    java_info = st.get("java", {})
    table.add_row("Ready to Start Spark", str(st["ready"]))
    table.add_row("Python Executable", st["python_executable"])
    table.add_row("Python Version", st["python_version"])
    table.add_row(
        "Java Runtime",
        f"available={java_info.get('available')} "
        f"(v{java_info.get('major_version')}, {java_info.get('raw_version')})",
    )
    table.add_row("JAVA_HOME", str(java_info.get("java_home") or "<unset>"))
    table.add_row("PySpark Version", st["pyspark_version"] or "<not installed>")
    table.add_row("Spark Master", f"{st['master']} (single-machine local mode)")
    table.add_row(
        "Driver Memory / Shuffles",
        f"{st['driver_memory']} / {st['shuffle_partitions']} partitions",
    )
    table.add_row(
        "Iceberg JAR Cached",
        f"{st['iceberg_jar_exists']} ({st['iceberg_jar_path']})",
    )
    table.add_row(
        "BareLocalFileSystem JAR",
        f"{st['bare_local_fs_jar_exists']} ({st['bare_local_fs_jar_path']})",
    )
    table.add_row("Configured FS Impl", st["filesystem_impl"])
    table.add_row("Warehouse URI", st["warehouse_uri"])
    table.add_row(
        "SQLite History",
        f"runs={st['recorded_runs']}, snapshots={st['recorded_snapshots']}, "
        f"evolutions={st['recorded_schema_evolutions']}, benchmarks={st['recorded_benchmarks']}",
    )
    console.print(table)


@spark_app.command("validate")
def validate(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Start local SparkSession briefly to verify BareLocalFileSystem & Iceberg catalog."""
    svc = _svc_or_exit(project_root)
    res = svc.validate(stop_after=True)
    if not res.get("valid"):
        console.print(f"[red]Validation failed:[/red] {res.get('error', res)}")
        raise typer.Exit(code=1)
    sess = res["session"]
    console.print(
        f"[green]Spark + Iceberg Validation PASSED[/green] | "
        f"Spark={sess['spark_version']} | Hadoop={sess['hadoop_version']} | "
        f"FS Verified={sess['selected_bare_local_fs']} "
        f"({sess['raw_fs_class_for_file_scheme']}) | "
        f"Tables={res['table_count']} -> {res['tables']}"
    )


@spark_app.command("generate-data")
def generate_data(
    orders: int = typer.Option(
        250000,
        "--orders",
        min=100,
        help="Target order row count (allowed tiers: 100000, 250000, 500000, 1000000).",
    ),
    seed: int = typer.Option(42, "--seed", help="Deterministic RNG seed."),
    allow_custom_size: bool = typer.Option(
        False,
        "--allow-custom-size",
        help="Allow non-tier sizes for custom testing.",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Generate chunked synthetic Parquet benchmark dataset in data/spark_benchmarks/."""
    svc = _svc_or_exit(project_root)
    try:
        res = svc.generate_scale_data(
            orders_count=orders,
            seed=seed,
            allow_custom_size=allow_custom_size,
        )
    except ValueError as exc:
        console.print(f"[red]Invalid scale size:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    console.print(
        f"[green]Generated Spark scale dataset:[/green]\n"
        f"  Customers ({res['customers_count']:,} rows, {res['customers_size_mb']} MB): "
        f"{res['customers_path']}\n"
        f"  Orders ({res['orders_count']:,} rows, {res['orders_size_mb']} MB): "
        f"{res['orders_path']}\n"
        f"  Elapsed: {res['elapsed_seconds']}s | Peak RSS: {res['peak_python_rss_mb']} MB | "
        f"Provenance: {res['execution_provenance']} / {res['business_data_provenance']}"
    )


@spark_app.command("run-batch")
def run_batch(
    reconcile_duckdb: bool = typer.Option(
        True,
        "--reconcile-duckdb/--no-reconcile-duckdb",
        help="Verify Spark Gold output matches DuckDB baseline.",
    ),
    enforce_quality_gate: bool = typer.Option(
        True,
        "--enforce-quality-gate/--no-enforce-quality-gate",
        help="Quarantine invalid records and enforce Phase 1 quality gates.",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Execute Bronze -> Silver -> Gold Spark batch pipelines into Iceberg catalog."""
    svc = _svc_or_exit(project_root)
    res = svc.run_batch(
        reconcile_duckdb=reconcile_duckdb,
        enforce_quality_gate=enforce_quality_gate,
        stop_after=True,
    )

    table = Table(title="TraceGuard Spark + Iceberg Batch Execution", box=box.ASCII)
    table.add_column("Pipeline")
    table.add_column("Status")
    table.add_column("Bronze", justify="right")
    table.add_column("Silver/Gold", justify="right")
    table.add_column("Quarantine", justify="right")
    table.add_column("Duration (s)", justify="right")
    table.add_column("Snapshot ID")

    c = res["customers"]
    o = res["orders"]
    g = res["daily_revenue"]
    table.add_row(
        c["pipeline_name"],
        c["status"],
        str(c["bronze_count"]),
        str(c["silver_count"]),
        str(c["quarantine_count"]),
        str(c["duration_seconds"]),
        str(c["silver_snapshot_id"] or "-"),
    )
    table.add_row(
        o["pipeline_name"],
        o["status"],
        str(o["bronze_count"]),
        str(o["silver_count"]),
        str(o["quarantine_count"]),
        str(o["duration_seconds"]),
        str(o["silver_snapshot_id"] or "-"),
    )
    table.add_row(
        g["pipeline_name"],
        g["status"],
        "-",
        str(g["gold_count"]),
        "0",
        str(g["duration_seconds"]),
        str(g["gold_snapshot_id"] or "-"),
    )
    console.print(table)
    rec = g.get("reconciliation", {})
    console.print(
        f"DuckDB Reconciliation: [bold]{rec.get('status')}[/bold] | "
        f"Spark Rev={rec.get('spark_total_revenue')} vs "
        f"DuckDB Rev={rec.get('duckdb_total_revenue')} | "
        f"Max Daily Diff={rec.get('max_daily_revenue_diff')} | "
        f"Phase 3 Lineage Versions Recorded={res['lineage_versions_recorded']}"
    )


@spark_app.command("tables")
def tables(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """List Iceberg tables in the traceguard catalog."""
    svc = _svc_or_exit(project_root)
    rows = svc.list_tables(stop_after=True)
    table = Table(title="TraceGuard Iceberg Catalog Tables", box=box.ASCII)
    table.add_column("Iceberg Table")
    table.add_column("Layer")
    table.add_column("Row Count", justify="right")
    table.add_column("Snapshots", justify="right")
    table.add_column("Latest Snapshot ID")
    for r in rows:
        table.add_row(
            r["table_name"],
            str(r["namespace"]).upper(),
            str(r["record_count"]),
            str(r["snapshot_count"]),
            str(r["current_snapshot_id"] or "-"),
        )
    console.print(table)


@spark_app.command("snapshots")
def snapshots(
    table_name: str = typer.Option(
        "gold.daily_revenue",
        "--table",
        help="Table name (e.g., gold.daily_revenue or traceguard.silver.orders).",
    ),
    limit: int = typer.Option(20, "--limit", min=1, help="Max snapshots to inspect."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect Apache Iceberg snapshot metadata for a table."""
    svc = _svc_or_exit(project_root)
    snaps = svc.list_snapshots(table_name, limit=limit, stop_after=True)
    if not snaps:
        console.print(f"[yellow]No snapshots found for {table_name}.[/yellow]")
        return

    tbl = Table(title=f"Iceberg Snapshots: {table_name}", box=box.ASCII)
    tbl.add_column("Snapshot ID")
    tbl.add_column("Parent ID")
    tbl.add_column("Committed At")
    tbl.add_column("Operation")
    tbl.add_column("Added", justify="right")
    tbl.add_column("Total", justify="right")
    tbl.add_column("Files", justify="right")
    for s in snaps:
        tbl.add_row(
            s["snapshot_id"],
            s["parent_id"] or "-",
            s["committed_at"],
            s["operation"],
            str(s["added_records"] if s["added_records"] is not None else "-"),
            str(s["total_records"] if s["total_records"] is not None else "-"),
            str(s["total_files"] if s["total_files"] is not None else "-"),
        )
    console.print(tbl)


@spark_app.command("time-travel")
def time_travel(
    table_name: str = typer.Option("gold.daily_revenue", "--table", help="Iceberg table name."),
    snapshot_id: str = typer.Option(..., "--snapshot-id", help="Historical Iceberg snapshot ID."),
    limit: int = typer.Option(10, "--limit", min=1, max=100, help="Sample rows to print."),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Query historical Iceberg state using VERSION AS OF."""
    svc = _svc_or_exit(project_root)
    res = svc.time_travel(table_name, snapshot_id, limit=limit, stop_after=True)
    console.print(
        f"Table: [bold]{res['table_name']}[/bold] | "
        f"Snapshot: [bold]{res['snapshot_id']}[/bold] | "
        f"Rows at Snapshot: {res['historical_row_count']} | "
        f"Current Rows: {res['latest_row_count']}"
    )
    console.print(json.dumps(res["sample_rows"], indent=2, default=str))


@spark_app.command("evolve-schema")
def evolve_schema(
    table_name: str = typer.Option("silver.orders", "--table", help="Target Iceberg table."),
    column: str = typer.Option(..., "--column", help="New nullable column name."),
    column_type: str = typer.Option(
        "STRING",
        "--type",
        help="Supported safe Iceberg primitive type (STRING, INT, BIGINT, DOUBLE, BOOLEAN).",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Safely evolve Iceberg table schema by adding a nullable column."""
    svc = _svc_or_exit(project_root)
    try:
        res = svc.evolve_schema(
            table_name,
            column_name=column,
            column_type=column_type,
            stop_after=True,
        )
    except ValueError as exc:
        console.print(f"[red]Schema evolution rejected:[/red] {exc}")
        raise typer.Exit(code=1) from exc
    console.print(
        f"Schema Evolution [bold]{res['status']}[/bold] on {res['table_name']} | "
        f"Column: {res['column_name']} ({res['column_type']}) | "
        f"Schema Columns: {len(res['new_schema'])}"
    )


@spark_app.command("benchmark")
def benchmark(
    orders: int = typer.Option(
        250000,
        "--orders",
        min=100,
        help="Benchmark scale tier (100000, 250000, 500000, 1000000).",
    ),
    trials: int = typer.Option(3, "--trials", min=1, max=10, help="Measured timing trials."),
    warmup: int = typer.Option(1, "--warmup", min=0, max=3, help="Warm-up iterations."),
    seed: int = typer.Option(42, "--seed", help="Seed matching scale dataset."),
    allow_custom_size: bool = typer.Option(
        False,
        "--allow-custom-size",
        help="Allow custom order count outside default scale tiers.",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Benchmark DuckDB vs Apache Spark + Iceberg Gold aggregation."""
    svc = _svc_or_exit(project_root)
    try:
        res = svc.run_benchmark(
            orders_count=orders,
            seed=seed,
            trials=trials,
            warmup=warmup,
            allow_custom_size=allow_custom_size,
            stop_after=True,
        )
    except (FileNotFoundError, ValueError) as exc:
        console.print(f"[red]Benchmark error:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    tbl = Table(
        title=f"DuckDB vs Spark + Iceberg Benchmark ({res['scale_tier_orders']:,} Orders)",
        box=box.ASCII,
    )
    tbl.add_column("Metric")
    tbl.add_column("DuckDB", justify="right")
    tbl.add_column("Spark + Iceberg", justify="right")
    tbl.add_row(
        "Median Duration (s)",
        f"{res['duckdb_median_s']:.4f}",
        f"{res['spark_median_s']:.4f}",
    )
    tbl.add_row("P95 Duration (s)", f"{res['duckdb_p95_s']:.4f}", f"{res['spark_p95_s']:.4f}")
    tbl.add_row(
        "Throughput (rows/sec)",
        f"{res['duckdb_rows_per_sec']:,.0f}",
        f"{res['spark_rows_per_sec']:,.0f}",
    )
    tbl.add_row("Output Rows", str(res["duckdb_output_rows"]), str(res["spark_output_rows"]))
    tbl.add_row(
        "Gold Total Revenue",
        f"{res['duckdb_total_revenue']:,.2f}",
        f"{res['spark_total_revenue']:,.2f}",
    )
    console.print(tbl)
    console.print(
        f"Faster Engine (this workload): [bold]{res['faster_engine']}[/bold] | "
        f"Reconciliation Passed={res['reconciliation_passed']} "
        f"(max diff={res['max_revenue_diff']}) | "
        f"Peak Python RSS={res['peak_python_rss_mb']} MB | "
        f"Report saved -> {res['report_path']}"
    )
    console.print(f"[dim]{res['interpretation_note']}[/dim]")


@spark_app.command("benchmark-report")
def benchmark_report(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Display the latest recorded DuckDB vs Spark benchmark report without starting Spark."""
    svc = _svc_or_exit(project_root)
    report = svc.latest_benchmark_report()
    if not report:
        console.print("[yellow]No Spark vs DuckDB benchmark reports recorded yet.[/yellow]")
        return
    console.print(json.dumps(report, indent=2, default=str))


# ==============================================================================
# PHASE 7B: TRACEGUARD SPARK STREAMING SUBGROUP
# ==============================================================================


def _stream_svc_or_exit(project_root: Path | None) -> SparkStreamingService:
    try:
        cfg = load_config(project_root)
    except ConfigurationError as exc:
        console.print(f"[red]Configuration error:[/red] {exc}")
        raise typer.Exit(code=1) from exc
    return SparkStreamingService(cfg)


@spark_streaming_app.command("validate")
def streaming_validate(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Validate Spark SQL Kafka 4.1.4 connector JARs, Iceberg tables, & Kafka broker."""
    svc = _stream_svc_or_exit(project_root)
    res = svc.validate(stop_after=True)
    if not res.get("valid"):
        console.print(f"[red]Spark streaming validation failed:[/red] {res}")
        raise typer.Exit(code=1)
    console.print(
        f"[green]Spark Kafka Connector Validation PASSED[/green] | "
        f"Spark={res['spark_version']} | Hadoop={res['hadoop_version']} | "
        f"Broker Online={res['broker_online']} ({res['bootstrap_servers']}) | "
        f"Group={res['consumer_group_id']} | Tables={res['streaming_tables']}"
    )


@spark_streaming_app.command("status")
def streaming_status(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect Spark streaming prerequisites, checkpoints, broker, & SQLite metrics."""
    svc = _stream_svc_or_exit(project_root)
    st = svc.status()
    tbl = Table(title="TraceGuard Spark Structured Streaming Status", box=box.ASCII)
    tbl.add_column("Property")
    tbl.add_column("Value")
    tbl.add_row("Streaming JARs Ready", str(st["streaming_jars_ready"]))
    tbl.add_row("Connector Coordinate", str(st["connector_coordinate"]))
    tbl.add_row(
        "Kafka Broker",
        f"{st['broker_connection_state']} ({st['bootstrap_servers']})",
    )
    tbl.add_row("Consumer Group Prefix", str(st["consumer_group_id"]))
    tbl.add_row("Topics (DLQ excluded)", ", ".join(st["topics"]))
    ev_cp = st["checkpoints"]["events_query"]
    tbl.add_row(
        "Events Checkpoint",
        f"exists={ev_cp['exists']} | last_offset={ev_cp['last_offset_batch_id']} | "
        f"last_commit={ev_cp['last_committed_batch_id']} | path={ev_cp['path']}",
    )
    m_cp = st["checkpoints"]["metrics_query"]
    tbl.add_row(
        "Metrics 1m Checkpoint",
        f"exists={m_cp['exists']} | last_offset={m_cp['last_offset_batch_id']} | "
        f"last_commit={m_cp['last_committed_batch_id']}",
    )
    tbl.add_row(
        "SQLite Streaming Counts",
        f"runs={len(st['runs'])}, batches={len(st['batches'])}, "
        f"metrics_1m={len(st['metrics_1m'])}, rejected={len(st['rejected_recent'])}",
    )
    console.print(tbl)


@spark_streaming_app.command("run")
def streaming_run(
    topics: str | None = typer.Option(
        None,
        "--topics",
        help="Comma-separated operational Kafka topics (DLQ never allowed).",
    ),
    starting_offsets: str = typer.Option(
        "latest",
        "--starting-offsets",
        help="Initial offsets: 'latest' or 'earliest' (checkpoint overrides on resume).",
    ),
    max_offsets_per_trigger: int = typer.Option(
        200, "--max-offsets-per-trigger", min=1, max=10000, help="Bounded trigger batch size."
    ),
    processing_interval: int = typer.Option(
        10, "--processing-interval", min=1, max=300, help="Micro-batch trigger seconds."
    ),
    duration_seconds: float = typer.Option(
        30.0, "--duration-seconds", min=5.0, help="Bounded foreground run duration (Ctrl+C stops)."
    ),
    checkpoint_path: Path | None = typer.Option(
        None, "--checkpoint-path", help="Custom checkpoint base directory."
    ),
    available_now: bool = typer.Option(
        False, "--available-now", help="Process available offsets cleanly and stop."
    ),
    allow_data_loss: bool = typer.Option(
        False,
        "--allow-data-loss",
        help="Explicitly override failOnDataLoss=true to continue past unavailable offsets.",
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Start foreground Kafka -> Spark Structured Streaming -> Iceberg ingestion."""
    svc = _stream_svc_or_exit(project_root)
    topic_list = [t.strip() for t in topics.split(",") if t.strip()] if topics else None
    fail_override: bool | None = None
    if allow_data_loss:
        console.print(
            "[yellow]WARNING:[/yellow] --allow-data-loss enabled (failOnDataLoss=false). "
            "Unavailable Kafka offsets will be skipped instead of failing the query."
        )
        fail_override = False
    try:
        res = svc.run_streaming(
            topics=topic_list,
            starting_offsets=starting_offsets,
            max_offsets_per_trigger=max_offsets_per_trigger,
            trigger_interval_seconds=processing_interval,
            duration_seconds=duration_seconds,
            checkpoint_base_override=checkpoint_path,
            available_now=available_now,
            fail_on_data_loss=fail_override,
            stop_after=True,
        )
    except (SparkEnvironmentError, ValueError) as exc:
        console.print(f"[red]Streaming run stopped:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    mem = res.get("memory", {})
    console.print(
        f"[green]Streaming Run {res['status']}[/green] | RunID={res['stream_run_id']} | "
        f"Accepted={res['accepted_events']} | Rejected={res['rejected_events']} | "
        f"Duplicates={res['duplicate_events']} | Late={res.get('late_events', 0)} | "
        f"Batches={res['micro_batches_committed']} | "
        f"MetricsRows={res.get('metrics_rows_written', 0)} | "
        f"JavaRSS={mem.get('java_rss_mb', 0.0)}MB | "
        f"PythonRSS={mem.get('python_rss_mb', 0.0)}MB | "
        f"KafkaMB={mem.get('kafka_container_mb')}"
    )


@spark_streaming_app.command("tables")
def streaming_tables(
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect Phase 7B Iceberg streaming tables in traceguard.streaming."""
    svc = _stream_svc_or_exit(project_root)
    rows = svc.list_streaming_tables(stop_after=True)
    tbl = Table(title="Iceberg Streaming Tables", box=box.ASCII)
    tbl.add_column("Table Name")
    tbl.add_column("Records", justify="right")
    tbl.add_column("Files", justify="right")
    tbl.add_column("Snapshots", justify="right")
    tbl.add_column("Latest Snapshot ID")
    for r in rows:
        tbl.add_row(
            r["table_name"],
            str(r["record_count"]),
            str(r["data_file_count"]),
            str(r["snapshot_count"]),
            str(r["current_snapshot_id"] or "-"),
        )
    console.print(tbl)


@spark_streaming_app.command("metrics")
def streaming_metrics(
    limit: int = typer.Option(25, "--limit", min=1, max=200),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Display 1-minute event-time streaming aggregations recorded in SQLite."""
    svc = _stream_svc_or_exit(project_root)
    rows = svc.repo.list_metrics_1m(limit=limit)
    if not rows:
        console.print("[yellow]No 1-minute event-time streaming metrics recorded yet.[/yellow]")
        return
    tbl = Table(title="1-Minute Event-Time Pipeline Metrics", box=box.ASCII)
    tbl.add_column("Window Start")
    tbl.add_column("Pipeline")
    tbl.add_column("Event Type")
    tbl.add_column("Count", justify="right")
    tbl.add_column("Fail", justify="right")
    tbl.add_column("QualFail", justify="right")
    tbl.add_column("Anomaly", justify="right")
    for r in rows:
        tbl.add_row(
            str(r["window_start"])[:19],
            str(r["pipeline_name"]),
            str(r["event_type"]),
            str(r["event_count"]),
            str(r["failure_count"]),
            str(r["quality_failure_count"]),
            str(r["anomaly_count"]),
        )
    console.print(tbl)


@spark_streaming_app.command("rejected")
def streaming_rejected(
    limit: int = typer.Option(25, "--limit", min=1, max=200),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect quarantined malformed/rejected Kafka event records safely."""
    svc = _stream_svc_or_exit(project_root)
    rows = svc.list_rejected_sqlite(limit=limit)
    if not rows:
        console.print("[green]No rejected streaming events recorded.[/green]")
        return
    tbl = Table(title="Rejected Kafka Streaming Events (Redacted)", box=box.ASCII)
    tbl.add_column("Reason")
    tbl.add_column("Topic")
    tbl.add_column("Part:Off")
    tbl.add_column("Event ID")
    tbl.add_column("Excerpt")
    for r in rows:
        tbl.add_row(
            str(r["validation_failure_reason"]),
            str(r["kafka_topic"]),
            f"{r['kafka_partition']}:{r['kafka_offset']}",
            str(r.get("event_id") or "-"),
            str(r["redacted_message_excerpt"])[:70],
        )
    console.print(tbl)


@spark_streaming_app.command("snapshots")
def streaming_snapshots(
    table_name: str = typer.Option(
        "streaming.operational_events",
        "--table",
        help="Streaming Iceberg table (operational_events, rejected_events, pipeline_metrics_1m).",
    ),
    limit: int = typer.Option(20, "--limit", min=1, max=100),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Inspect Iceberg snapshots for a streaming lakehouse table."""
    svc = _stream_svc_or_exit(project_root)
    snaps = svc.list_streaming_snapshots(table_name, limit=limit, stop_after=True)
    if not snaps:
        console.print(f"[yellow]No snapshots recorded for {table_name}.[/yellow]")
        return
    tbl = Table(title=f"Iceberg Streaming Snapshots: {table_name}", box=box.ASCII)
    tbl.add_column("Snapshot ID")
    tbl.add_column("Committed At")
    tbl.add_column("Operation")
    tbl.add_column("Added", justify="right")
    tbl.add_column("Total", justify="right")
    for s in snaps:
        tbl.add_row(
            s["snapshot_id"],
            s["committed_at"],
            s["operation"],
            str(s["added_records"] if s["added_records"] is not None else "-"),
            str(s["total_records"] if s["total_records"] is not None else "-"),
        )
    console.print(tbl)


@spark_streaming_app.command("test")
def streaming_live_test(
    events: int = typer.Option(
        100, "--events", min=10, max=2000, help="Valid events to publish and verify."
    ),
    project_root: Path | None = typer.Option(None, "--project-root", help="Project root path."),
) -> None:
    """Run bounded live Kafka KRaft -> Spark -> Iceberg test with checkpoint restart."""
    svc = _stream_svc_or_exit(project_root)
    try:
        res = svc.run_live_integration_test(events=events, stop_after=True)
    except SparkEnvironmentError as exc:
        console.print(f"[red]Live test skipped/unavailable:[/red] {exc}")
        raise typer.Exit(code=1) from exc
    console.print(json.dumps(res, indent=2, default=str))
