"""Unified non-intrusive system health model across all TraceGuard subsystems."""

from __future__ import annotations

import shutil
import time
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

import duckdb
from pydantic import BaseModel, Field
from pyspark.sql import SparkSession

from traceguard.ai.ollama_client import OllamaClient, _model_matches
from traceguard.config.loader import TraceGuardConfig
from traceguard.metadata.database import sqlite_connection
from traceguard.recovery.registry import list_registered_actions
from traceguard.spark_engine.config import resolve_spark_paths
from traceguard.spark_engine.runtime import inspect_spark_runtime_status
from traceguard.spark_engine.streaming_metrics import SparkStreamingRepository
from traceguard.spark_engine.streaming_reliability import inspect_checkpoint_directories
from traceguard.streaming.outbox import StreamingMetadataRepository
from traceguard.streaming.topics import TopicAdminService


class HealthStatus(StrEnum):
    """Standardized health verdict across batch, streaming, lakehouse, ML, AI, & recovery."""

    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    OFFLINE = "OFFLINE"
    NOT_CONFIGURED = "NOT_CONFIGURED"
    UNKNOWN = "UNKNOWN"


class ComponentHealth(BaseModel):
    """Observed lightweight availability & readiness status for one subsystem."""

    component: str
    category: str
    status: HealthStatus
    summary: str
    latency_ms: float = 0.0
    details: dict[str, Any] = Field(default_factory=dict)


class SystemHealthReport(BaseModel):
    """Aggregated platform health report across all 14 monitored subsystems."""

    checked_at: str
    overall_status: HealthStatus
    healthy_count: int = 0
    degraded_count: int = 0
    offline_count: int = 0
    not_configured_count: int = 0
    unknown_count: int = 0
    components: list[ComponentHealth] = Field(default_factory=list)


def _timed_probe(fn: Any) -> tuple[Any, float]:
    t0 = time.perf_counter()
    res = fn()
    return res, round((time.perf_counter() - t0) * 1000.0, 2)


def _check_sqlite(cfg: TraceGuardConfig) -> ComponentHealth:
    db_path = cfg.storage.metadata_db
    if not db_path.exists():
        return ComponentHealth(
            component="sqlite_metadata",
            category="Metadata & Analytical Storage",
            status=HealthStatus.NOT_CONFIGURED,
            summary=f"SQLite metadata file not initialized at {db_path}.",
        )
    try:
        def _probe() -> dict[str, Any]:
            with sqlite_connection(db_path) as conn:
                conn.execute("SELECT 1").fetchone()
                jm = conn.execute("PRAGMA journal_mode;").fetchone()[0]
                tbls = conn.execute(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table'"
                ).fetchone()[0]
                fts = conn.execute(
                    "SELECT COUNT(*) FROM sqlite_master WHERE name='rag_chunks_fts'"
                ).fetchone()[0]
            return {"journal_mode": jm, "tables": int(tbls), "fts5_ready": bool(fts)}

        info, lat = _timed_probe(_probe)
        status = HealthStatus.HEALTHY if info["tables"] > 0 else HealthStatus.DEGRADED
        return ComponentHealth(
            component="sqlite_metadata",
            category="Metadata & Analytical Storage",
            status=status,
            summary=(
                f"SQLite reachable ({info['tables']} tables, journal={info['journal_mode']}, "
                f"fts5={info['fts5_ready']})."
            ),
            latency_ms=lat,
            details=info,
        )
    except Exception as exc:
        return ComponentHealth(
            component="sqlite_metadata",
            category="Metadata & Analytical Storage",
            status=HealthStatus.OFFLINE,
            summary=f"SQLite probe failed: {exc}",
        )


def _check_duckdb(cfg: TraceGuardConfig) -> ComponentHealth:
    try:
        gold_file = cfg.storage.gold_dir / "daily_revenue.parquet"

        def _probe() -> dict[str, Any]:
            con = duckdb.connect()
            try:
                val = con.execute("SELECT 1").fetchone()[0]
                gold_rows = None
                if gold_file.is_file():
                    gold_rows = int(
                        con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(gold_file)])
                        .fetchone()[0]
                    )
                return {"select_1": int(val), "gold_rows": gold_rows}
            finally:
                con.close()

        info, lat = _timed_probe(_probe)
        return ComponentHealth(
            component="duckdb_engine",
            category="Metadata & Analytical Storage",
            status=HealthStatus.HEALTHY,
            summary=(
                f"DuckDB {duckdb.__version__} operational"
                + (
                    f" (Gold Parquet rows={info['gold_rows']})"
                    if info["gold_rows"] is not None
                    else " (Gold Parquet not generated yet)"
                )
            ),
            latency_ms=lat,
            details=info,
        )
    except Exception as exc:
        return ComponentHealth(
            component="duckdb_engine",
            category="Metadata & Analytical Storage",
            status=HealthStatus.OFFLINE,
            summary=f"DuckDB check failed: {exc}",
        )


def _check_spark_runtime(cfg: TraceGuardConfig) -> ComponentHealth:
    try:
        def _probe() -> dict[str, Any]:
            env = inspect_spark_runtime_status(cfg)
            env["active_jvm_session"] = SparkSession.getActiveSession() is not None
            return env

        info, lat = _timed_probe(_probe)
        status = HealthStatus.HEALTHY if info["ready"] else HealthStatus.DEGRADED
        java_ver = (info.get("java") or {}).get("major_version")
        return ComponentHealth(
            component="spark_runtime",
            category="Lakehouse Compute",
            status=status,
            summary=(
                f"PySpark={info['pyspark_version']}, Java={java_ver}, "
                f"IcebergJAR={info['iceberg_jar_exists']}, "
                f"StreamingJARs={info['streaming_jars_ready']}, "
                f"ActiveJVM={info['active_jvm_session']}"
            ),
            latency_ms=lat,
            details=info,
        )
    except Exception as exc:
        return ComponentHealth(
            component="spark_runtime",
            category="Lakehouse Compute",
            status=HealthStatus.UNKNOWN,
            summary=f"Spark runtime inspection failed: {exc}",
        )


def _check_iceberg_catalog(cfg: TraceGuardConfig) -> ComponentHealth:
    paths = resolve_spark_paths(cfg)
    wh = paths.warehouse_dir
    if not wh.exists():
        return ComponentHealth(
            component="iceberg_catalog",
            category="Lakehouse Compute",
            status=HealthStatus.NOT_CONFIGURED,
            summary=f"Iceberg warehouse directory not initialized at {wh}.",
        )
    hints = sorted(wh.rglob("version-hint.text"))
    if not hints:
        return ComponentHealth(
            component="iceberg_catalog",
            category="Lakehouse Compute",
            status=HealthStatus.DEGRADED,
            summary=f"Iceberg warehouse exists at {wh}, but no tables committed yet.",
            details={"warehouse_dir": str(wh), "table_count": 0},
        )
    return ComponentHealth(
        component="iceberg_catalog",
        category="Lakehouse Compute",
        status=HealthStatus.HEALTHY,
        summary=f"HadoopCatalog initialized with {len(hints)} table(s) at {wh}.",
        details={
            "warehouse_dir": str(wh),
            "table_count": len(hints),
            "tables": [h.parent.parent.name for h in hints],
        },
    )


def _check_kafka_broker(cfg: TraceGuardConfig) -> ComponentHealth:
    if not cfg.streaming_config.kafka.enabled:
        return ComponentHealth(
            component="kafka_broker",
            category="Kafka Event Streaming",
            status=HealthStatus.NOT_CONFIGURED,
            summary="Kafka streaming is disabled in streaming.yaml.",
        )
    try:
        st, lat = _timed_probe(lambda: TopicAdminService(cfg).get_broker_status())
        if not st.available:
            return ComponentHealth(
                component="kafka_broker",
                category="Kafka Event Streaming",
                status=HealthStatus.OFFLINE,
                summary=f"Kafka offline at {st.bootstrap_servers}: {st.message}",
                latency_ms=lat,
                details={"bootstrap_servers": st.bootstrap_servers},
            )
        topic_names = {t["topic"] for t in st.topics}
        expected = {
            cfg.streaming_config.topics.pipeline_events.name,
            cfg.streaming_config.topics.quality_events.name,
            cfg.streaming_config.topics.anomaly_events.name,
            cfg.streaming_config.topics.incident_events.name,
            cfg.streaming_config.topics.lineage_events.name,
            cfg.streaming_config.topics.recovery_events.name,
            cfg.streaming_config.topics.dlq.name,
        }
        missing = sorted(expected - topic_names)
        status = HealthStatus.HEALTHY if not missing else HealthStatus.DEGRADED
        return ComponentHealth(
            component="kafka_broker",
            category="Kafka Event Streaming",
            status=status,
            summary=(
                f"Kafka online at {st.bootstrap_servers} (cluster={st.cluster_id}, "
                f"topics={len(st.topics)}, missing={len(missing)})."
            ),
            latency_ms=lat,
            details={
                "bootstrap_servers": st.bootstrap_servers,
                "cluster_id": st.cluster_id,
                "missing_topics": missing,
            },
        )
    except Exception as exc:
        return ComponentHealth(
            component="kafka_broker",
            category="Kafka Event Streaming",
            status=HealthStatus.UNKNOWN,
            summary=f"Kafka broker check failed: {exc}",
        )


def _check_kafka_outbox(cfg: TraceGuardConfig) -> ComponentHealth:
    if not cfg.storage.metadata_db.exists():
        return ComponentHealth(
            component="kafka_outbox",
            category="Kafka Event Streaming",
            status=HealthStatus.NOT_CONFIGURED,
            summary="SQLite database not initialized.",
        )
    try:
        summary, lat = _timed_probe(
            lambda: StreamingMetadataRepository(cfg.storage.metadata_db).get_outbox_summary()
        )
        counts = summary.get("counts", {})
        failed = int(counts.get("FAILED", 0))
        pending = int(counts.get("PENDING", 0))
        status = HealthStatus.DEGRADED if failed > 0 or pending > 100 else HealthStatus.HEALTHY
        return ComponentHealth(
            component="kafka_outbox",
            category="Kafka Event Streaming",
            status=status,
            summary=(
                f"Outbox pending={pending}, failed={failed}, "
                f"published={counts.get('PUBLISHED', 0)}."
            ),
            latency_ms=lat,
            details=summary,
        )
    except Exception as exc:
        return ComponentHealth(
            component="kafka_outbox",
            category="Kafka Event Streaming",
            status=HealthStatus.UNKNOWN,
            summary=f"Outbox probe failed: {exc}",
        )


def _check_kafka_consumer(cfg: TraceGuardConfig) -> ComponentHealth:
    if not cfg.storage.metadata_db.exists():
        return ComponentHealth(
            component="kafka_consumer",
            category="Kafka Event Streaming",
            status=HealthStatus.NOT_CONFIGURED,
            summary="SQLite database not initialized.",
        )
    try:
        repo = StreamingMetadataRepository(cfg.storage.metadata_db)
        runs, lat = _timed_probe(lambda: repo.list_consumer_runs(limit=5))
        dlq = repo.list_dlq_entries(limit=10)
        latest = runs[0] if runs else None
        status = (
            HealthStatus.DEGRADED
            if (latest and latest.get("status") == "FAILED") or len(dlq) > 0
            else HealthStatus.HEALTHY
        )
        return ComponentHealth(
            component="kafka_consumer",
            category="Kafka Event Streaming",
            status=status,
            summary=(
                f"Consumer runs={len(runs)}, DLQ entries={len(dlq)}, "
                f"latest={latest['status'] if latest else 'NONE'}."
            ),
            latency_ms=lat,
            details={"recent_runs": len(runs), "dlq_count": len(dlq)},
        )
    except Exception as exc:
        return ComponentHealth(
            component="kafka_consumer",
            category="Kafka Event Streaming",
            status=HealthStatus.UNKNOWN,
            summary=f"Consumer status check failed: {exc}",
        )


def _check_spark_streaming_and_checkpoints(
    cfg: TraceGuardConfig,
) -> tuple[ComponentHealth, ComponentHealth]:
    cp_info = inspect_checkpoint_directories(cfg)
    ev_cp = cp_info["events_query"]
    m_cp = cp_info["metrics_query"]

    if not ev_cp["exists"] and not m_cp["exists"]:
        cp_health = ComponentHealth(
            component="checkpoint_paths",
            category="Lakehouse Streaming",
            status=HealthStatus.NOT_CONFIGURED,
            summary=f"No streaming checkpoints initialized at {cp_info['base_dir']}.",
            details=cp_info,
        )
    elif ev_cp["exists"] and ev_cp.get("last_committed_batch_id") is None:
        cp_health = ComponentHealth(
            component="checkpoint_paths",
            category="Lakehouse Streaming",
            status=HealthStatus.DEGRADED,
            summary="Streaming checkpoint directory exists without committed batches.",
            details=cp_info,
        )
    elif ev_cp.get("checkpoint_consistent") is False or m_cp.get("checkpoint_consistent") is False:
        cp_health = ComponentHealth(
            component="checkpoint_paths",
            category="Lakehouse Streaming",
            status=HealthStatus.DEGRADED,
            summary="Offset and commit log batch IDs differ (incomplete micro-batch).",
            details=cp_info,
        )
    else:
        cp_health = ComponentHealth(
            component="checkpoint_paths",
            category="Lakehouse Streaming",
            status=HealthStatus.HEALTHY,
            summary=(
                f"Checkpoints consistent (events batch={ev_cp.get('last_committed_batch_id')}, "
                f"metrics batch={m_cp.get('last_committed_batch_id')})."
            ),
            details=cp_info,
        )

    if not cfg.storage.metadata_db.exists():
        stream_health = ComponentHealth(
            component="spark_streaming_query",
            category="Lakehouse Streaming",
            status=HealthStatus.NOT_CONFIGURED,
            summary="SQLite metadata not initialized.",
        )
        return stream_health, cp_health

    try:
        runs = SparkStreamingRepository(cfg.storage.metadata_db).list_runs(limit=5)
        if not runs:
            stream_health = ComponentHealth(
                component="spark_streaming_query",
                category="Lakehouse Streaming",
                status=HealthStatus.NOT_CONFIGURED,
                summary="No Spark Structured Streaming runs executed yet.",
            )
        else:
            latest = runs[0]
            status = (
                HealthStatus.DEGRADED if latest.get("status") == "FAILED" else HealthStatus.HEALTHY
            )
            stream_health = ComponentHealth(
                component="spark_streaming_query",
                category="Lakehouse Streaming",
                status=status,
                summary=(
                    f"Latest run {latest['stream_run_id']}: {latest['status']} "
                    f"(accepted={latest['accepted_events']}, failOnDataLoss="
                    f"{cfg.spark_config.streaming.fail_on_data_loss})."
                ),
                details={"latest_run": latest},
            )
    except Exception as exc:
        stream_health = ComponentHealth(
            component="spark_streaming_query",
            category="Lakehouse Streaming",
            status=HealthStatus.UNKNOWN,
            summary=f"Streaming query check failed: {exc}",
        )
    return stream_health, cp_health


def _check_ollama_and_models(
    cfg: TraceGuardConfig,
) -> tuple[ComponentHealth, ComponentHealth, ComponentHealth]:
    o_cfg = cfg.ai_config.ollama
    if not o_cfg.base_url.strip():
        nc = ComponentHealth(
            component="ollama_service",
            category="Local AI & RAG",
            status=HealthStatus.NOT_CONFIGURED,
            summary="Ollama base_url is not configured.",
        )
        return (
            nc,
            nc.model_copy(update={"component": "embedding_model"}),
            nc.model_copy(update={"component": "llm_model"}),
        )

    try:
        client = OllamaClient(o_cfg)
        st, lat = _timed_probe(client.check_status)
    except Exception as exc:
        err = ComponentHealth(
            component="ollama_service",
            category="Local AI & RAG",
            status=HealthStatus.OFFLINE,
            summary=f"Ollama unreachable at {o_cfg.base_url}: {exc}",
        )
        return (
            err,
            err.model_copy(update={"component": "embedding_model"}),
            err.model_copy(update={"component": "llm_model"}),
        )

    if not st.available:
        off = ComponentHealth(
            component="ollama_service",
            category="Local AI & RAG",
            status=HealthStatus.OFFLINE,
            summary=st.status_message or f"Ollama offline at {o_cfg.base_url}.",
            latency_ms=lat,
        )
        return (
            off,
            ComponentHealth(
                component="embedding_model",
                category="Local AI & RAG",
                status=HealthStatus.OFFLINE,
                summary=f"Cannot verify {o_cfg.embedding_model}; Ollama service offline.",
            ),
            ComponentHealth(
                component="llm_model",
                category="Local AI & RAG",
                status=HealthStatus.OFFLINE,
                summary=f"Cannot verify {o_cfg.llm_model}; Ollama service offline.",
            ),
        )

    service_health = ComponentHealth(
        component="ollama_service",
        category="Local AI & RAG",
        status=HealthStatus.HEALTHY,
        summary=f"Localhost Ollama online at {o_cfg.base_url} ({len(st.installed_models)} models).",
        latency_ms=lat,
        details={"installed_models": st.installed_models},
    )
    emb_ok = any(_model_matches(m, o_cfg.embedding_model) for m in st.installed_models)
    llm_ok = any(_model_matches(m, o_cfg.llm_model) for m in st.installed_models)
    emb_health = ComponentHealth(
        component="embedding_model",
        category="Local AI & RAG",
        status=HealthStatus.HEALTHY if emb_ok else HealthStatus.DEGRADED,
        summary=(
            f"Embedding model '{o_cfg.embedding_model}' installed."
            if emb_ok
            else f"Embedding model '{o_cfg.embedding_model}' missing."
        ),
    )
    llm_health = ComponentHealth(
        component="llm_model",
        category="Local AI & RAG",
        status=HealthStatus.HEALTHY if llm_ok else HealthStatus.DEGRADED,
        summary=(
            f"LLM model '{o_cfg.llm_model}' installed."
            if llm_ok
            else f"LLM model '{o_cfg.llm_model}' missing."
        ),
    )
    return service_health, emb_health, llm_health


def _check_recovery_engine(cfg: TraceGuardConfig) -> ComponentHealth:
    actions = list_registered_actions()
    dirs_ready = all(
        d.exists()
        for d in (
            cfg.storage.recovery_backups_dir,
            cfg.storage.recovery_staging_dir,
            cfg.storage.recovery_artifacts_dir,
        )
    )
    status = HealthStatus.HEALTHY if actions and dirs_ready else HealthStatus.DEGRADED
    return ComponentHealth(
        component="recovery_engine",
        category="Deterministic Recovery",
        status=status,
        summary=(
            f"{len(actions)} allowlisted recovery handlers registered; "
            f"vault directories ready={dirs_ready}."
        ),
        details={"actions": [a.action.value for a in actions], "dirs_ready": dirs_ready},
    )


def _check_storage_availability(
    cfg: TraceGuardConfig, *, min_free_gb_warning: float = 5.0
) -> ComponentHealth:
    target = cfg.project_root if cfg.project_root.exists() else Path.cwd()
    usage = shutil.disk_usage(target)
    free_gb = round(usage.free / (1024**3), 2)
    total_gb = round(usage.total / (1024**3), 2)
    used_pct = round((usage.used / max(usage.total, 1)) * 100.0, 1)
    status = HealthStatus.HEALTHY if free_gb >= min_free_gb_warning else HealthStatus.DEGRADED
    summary = (
        f"{free_gb:.2f} GB free of {total_gb:.2f} GB ({used_pct}% used) on {target.drive or '/'}"
    )
    if free_gb < min_free_gb_warning:
        summary = f"LOW DISK SPACE WARNING: {summary} (< {min_free_gb_warning:.1f} GB threshold)"
    return ComponentHealth(
        component="storage_availability",
        category="Infrastructure & Disk",
        status=status,
        summary=summary,
        details={
            "free_gb": free_gb,
            "total_gb": total_gb,
            "used_pct": used_pct,
            "warning_threshold_gb": min_free_gb_warning,
        },
    )


def collect_system_health(
    config: TraceGuardConfig,
    *,
    min_free_gb_warning: float = 5.0,
) -> SystemHealthReport:
    """Run lightweight availability probes across all 14 TraceGuard subsystems."""
    stream_health, cp_health = _check_spark_streaming_and_checkpoints(config)
    ollama_health, emb_health, llm_health = _check_ollama_and_models(config)

    components = [
        _check_sqlite(config),
        _check_duckdb(config),
        _check_spark_runtime(config),
        _check_iceberg_catalog(config),
        _check_kafka_broker(config),
        _check_kafka_outbox(config),
        _check_kafka_consumer(config),
        stream_health,
        cp_health,
        ollama_health,
        emb_health,
        llm_health,
        _check_recovery_engine(config),
        _check_storage_availability(config, min_free_gb_warning=min_free_gb_warning),
    ]

    counts = {s: sum(1 for c in components if c.status == s) for s in HealthStatus}
    if counts[HealthStatus.DEGRADED] > 0 or counts[HealthStatus.OFFLINE] > 0:
        # Core offline SQLite marks OFFLINE; optional services offline mark DEGRADED
        sqlite_st = components[0].status
        overall = (
            HealthStatus.OFFLINE
            if sqlite_st == HealthStatus.OFFLINE
            else HealthStatus.DEGRADED
        )
    elif counts[HealthStatus.HEALTHY] == len(components):
        overall = HealthStatus.HEALTHY
    else:
        overall = HealthStatus.DEGRADED

    return SystemHealthReport(
        checked_at=datetime.now(UTC).isoformat(),
        overall_status=overall,
        healthy_count=counts[HealthStatus.HEALTHY],
        degraded_count=counts[HealthStatus.DEGRADED],
        offline_count=counts[HealthStatus.OFFLINE],
        not_configured_count=counts[HealthStatus.NOT_CONFIGURED],
        unknown_count=counts[HealthStatus.UNKNOWN],
        components=components,
    )
