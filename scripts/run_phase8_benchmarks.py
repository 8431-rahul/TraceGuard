"""Phase 8F reproducible multi-subsystem benchmark runner (16 GB RAM-safe sequential)."""

from __future__ import annotations

import json
import shutil
import sqlite3
import statistics
import tempfile
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from traceguard.ai.evaluation import OfflineDeterministicOllamaClient
from traceguard.ai.evidence_collector import IncidentEvidenceCollector
from traceguard.ai.investigator import IncidentInvestigator
from traceguard.ai.ollama_client import OllamaClient
from traceguard.config.loader import load_config
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.metadata.database import initialize_database
from traceguard.metadata.repository import MetadataRepository
from traceguard.pipelines.runner import run_all_pipelines
from traceguard.recovery.approval import ApprovalManager
from traceguard.recovery.models import RecoveryAction
from traceguard.recovery.service import RecoveryService
from traceguard.spark_engine.benchmark import (
    _run_duckdb_gold_once,
    generate_scale_benchmark_dataset,
    run_duckdb_vs_spark_benchmark,
)
from traceguard.spark_engine.config import resolve_spark_paths
from traceguard.spark_engine.session import stop_active_spark_session
from traceguard.spark_engine.streaming_reliability import measure_streaming_memory_mb
from traceguard.streaming.consumer import TraceGuardKafkaConsumer
from traceguard.streaming.models import EventType, TraceGuardEvent
from traceguard.streaming.outbox import StreamingMetadataRepository
from traceguard.streaming.producer import TraceGuardKafkaProducer
from traceguard.streaming.schema_registry import resolve_topic_and_key
from traceguard.streaming.topics import TopicAdminService, is_broker_reachable

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1)))))
    return round(ordered[idx], 4)


def _dir_size_mb(path: Path) -> float:
    if not path.exists():
        return 0.0
    total = sum(f.stat().st_size for f in path.rglob("*") if f.is_file())
    return round(total / (1024.0 * 1024.0), 3)


def _bench_kafka_publish_and_consume(cfg: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    broker_up = is_broker_reachable(cfg)
    pub_trials: list[float] = []
    con_trials: list[float] = []
    batch_size = 100

    # Prepare 100 valid events template
    raw_batch: list[tuple[str, str, bytes]] = []
    for i in range(batch_size):
        ev = TraceGuardEvent(
            event_id=str(uuid.uuid4()),
            event_type=EventType.PIPELINE_RUN_COMPLETED,
            event_timestamp=datetime.now(UTC).isoformat(),
            event_source="traceguard.phase8.benchmark",
            traceguard_run_id=f"bench-run-{i}",
            pipeline_name="orders_ingestion",
            correlation_id=f"bench-corr-{i}",
            payload={"execution_status": "SUCCESS", "records_read": 100, "records_written": 100},
        )
        topic, pkey = resolve_topic_and_key(ev, cfg)
        raw_batch.append((topic, pkey, ev.model_dump_json().encode("utf-8")))

    if broker_up:
        TopicAdminService(cfg).init_topics()
        producer = TraceGuardKafkaProducer(cfg)
        for _ in range(3):
            t0 = time.perf_counter()
            for topic, pkey, raw_b in raw_batch:
                # Fresh event_id per trial
                obj = json.loads(raw_b.decode("utf-8"))
                obj["event_id"] = str(uuid.uuid4())
                producer.publish_raw(
                    topic=topic,
                    key=pkey,
                    value_json=json.dumps(obj),
                    event_id=obj["event_id"],
                )
            pub_trials.append(round(time.perf_counter() - t0, 4))

    # Consumer processing benchmark in isolated tmp SQLite
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        tdp = Path(td)
        shutil.copytree(PROJECT_ROOT / "config", tdp / "config")
        t_cfg = load_config(tdp)
        t_cfg.storage.ensure_directories()
        initialize_database(t_cfg.storage.metadata_db)
        repo = StreamingMetadataRepository(t_cfg.storage.metadata_db)
        consumer = TraceGuardKafkaConsumer(t_cfg, repo=repo)
        for trial in range(3):
            t0 = time.perf_counter()
            for idx, (topic, _, raw_b) in enumerate(raw_batch):
                obj = json.loads(raw_b.decode("utf-8"))
                obj["event_id"] = f"cons-bench-{trial}-{idx}-{uuid.uuid4().hex[:6]}"
                consumer.process_raw_message(
                    topic=topic,
                    raw_value=json.dumps(obj).encode("utf-8"),
                    partition_id=0,
                    offset=idx,
                    consumer_group="traceguard-bench",
                )
            con_trials.append(round(time.perf_counter() - t0, 4))

    pub_res = {
        "available": broker_up,
        "events_per_trial": batch_size,
        "trials": len(pub_trials),
        "trial_seconds": pub_trials,
        "median_seconds": round(statistics.median(pub_trials), 4) if pub_trials else None,
        "p95_seconds": _p95(pub_trials) if pub_trials else None,
        "median_throughput_eps": (
            round(batch_size / statistics.median(pub_trials), 2) if pub_trials else None
        ),
    }
    con_med = statistics.median(con_trials)
    con_res = {
        "events_per_trial": batch_size,
        "trials": len(con_trials),
        "trial_seconds": con_trials,
        "median_seconds": round(con_med, 4),
        "p95_seconds": _p95(con_trials),
        "median_throughput_eps": round(batch_size / max(con_med, 1e-6), 2),
    }
    return pub_res, con_res


def _bench_rag_and_recovery() -> tuple[dict[str, Any], dict[str, Any]]:
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        tdp = Path(td)
        shutil.copytree(PROJECT_ROOT / "config", tdp / "config")
        cfg = load_config(tdp)
        cfg.storage.ensure_directories()
        initialize_database(cfg.storage.metadata_db)
        cfg.quality_config.datasets["customers"].record_count.warning_min = 40
        cfg.quality_config.datasets["customers"].record_count.fail_min = 30
        cfg.quality_config.datasets["orders"].record_count.warning_min = 150
        cfg.quality_config.datasets["orders"].record_count.fail_min = 100
        cfg.quality_config.datasets["daily_revenue"].record_count.warning_min = 1
        cfg.quality_config.datasets["daily_revenue"].record_count.fail_min = 1

        generate_demo_data(cfg.storage.raw_dir, seed=88, days=7, num_customers=60, num_orders=300)
        run_all_pipelines(config=cfg, seed=88)
        run_all_pipelines(
            config=cfg, fault="duplicate_burst", fault_target="orders_ingestion", seed=88
        )
        inc_id = str(
            next(
                i
                for i in MetadataRepository(cfg.storage.metadata_db).list_incidents()
                if i["pipeline_name"] == "orders_ingestion"
            )["incident_id"]
        )

        # RAG retrieval 3 trials using deterministic cached vector embeddings
        collector = IncidentEvidenceCollector(cfg)
        collected = collector.collect_for_incident(inc_id)
        offline_ai = OfflineDeterministicOllamaClient(cfg.ai_config.ollama)
        inv = IncidentInvestigator(cfg, ollama_client=offline_ai)
        inv.processor.index_items(collected, force_reindex=True)
        retriever = inv.retriever

        rag_trials_ms: list[float] = []
        hits_count = 0
        for _ in range(3):
            t0 = time.perf_counter()
            hits, _ = retriever.retrieve_with_metrics(
                f"{inc_id} orders_ingestion duplicate_burst root cause",
                incident_id=inc_id,
                pipeline_name="orders_ingestion",
                collected_evidence=collected,
            )
            rag_trials_ms.append(round((time.perf_counter() - t0) * 1000.0, 2))
            hits_count = len(hits)

        # Recovery execution 3 trials (fresh plan/approval/execution each trial)
        recovery = RecoveryService(cfg)
        rec_trials_s: list[float] = []
        for idx in range(3):
            t0 = time.perf_counter()
            plan = recovery.create_plan(
                incident_id=inc_id,
                action=RecoveryAction.REPLAY_FROM_RAW,
                affected_pipeline="orders_ingestion",
                operator_label=f"bench-{idx}",
            )
            recovery.run_dry_run(plan.plan_id, operator_label=f"bench-{idx}")
            recovery.approve_plan(
                plan.plan_id,
                operator_label=f"bench-{idx}",
                approval_phrase=ApprovalManager.expected_phrase(plan.plan_id),
            )
            exec_r = recovery.execute_plan(plan.plan_id, operator_label=f"bench-{idx}")
            assert exec_r.execution_status.value == "COMPLETED"
            rec_trials_s.append(round(time.perf_counter() - t0, 4))

        rag_res = {
            "evidence_items": len(collected),
            "hits_returned": hits_count,
            "trials": len(rag_trials_ms),
            "trial_ms": rag_trials_ms,
            "median_ms": round(statistics.median(rag_trials_ms), 2),
            "p95_ms": _p95(rag_trials_ms),
        }
        rec_med = statistics.median(rec_trials_s)
        rec_res = {
            "input_orders": 300,
            "trials": len(rec_trials_s),
            "trial_seconds": rec_trials_s,
            "median_seconds": round(rec_med, 4),
            "p95_seconds": _p95(rec_trials_s),
            "median_throughput_rps": round(300.0 / max(rec_med, 1e-6), 2),
        }
        return rag_res, rec_res


def main() -> None:
    cfg = load_config(PROJECT_ROOT)
    paths = resolve_spark_paths(cfg)
    paths.benchmark_reports_dir.mkdir(parents=True, exist_ok=True)

    # 1. Pure-Python / Kafka / RAG / Recovery BEFORE starting Spark JVM
    pub_res, con_res = _bench_kafka_publish_and_consume(cfg)
    rag_res, rec_res = _bench_rag_and_recovery()

    # 2. Batch 250k DuckDB vs Spark benchmark (isolated JVM shutdown afterward)
    ds_dir = paths.benchmarks_data_dir / "orders_250000_seed_42"
    if not (ds_dir / "orders.parquet").is_file():
        generate_scale_benchmark_dataset(cfg, num_orders=250000, seed=42)
    t_dcold0 = time.perf_counter()
    _run_duckdb_gold_once(
        ds_dir / "customers.parquet",
        ds_dir / "orders.parquet",
        paths.benchmark_reports_dir / "phase8_duckdb_cold_tmp.parquet",
    )
    duck_cold_s = round(time.perf_counter() - t_dcold0, 4)

    batch_res = run_duckdb_vs_spark_benchmark(
        cfg,
        orders_count=250000,
        seed=42,
        warmup=1,
        trials=3,
    )
    # Capture live JVM/Python/Kafka footprint right before stopping Spark
    from traceguard.spark_engine.session import get_or_create_spark_session

    spark, _, _ = get_or_create_spark_session(cfg)
    batch_mem = measure_streaming_memory_mb(spark, cfg)
    stop_active_spark_session()

    # 3. Read workspace Iceberg streaming batch stats + historical live Qwen3 metrics from SQLite
    con = sqlite3.connect(cfg.storage.metadata_db)
    con.row_factory = sqlite3.Row
    stream_batches = [
        dict(r)
        for r in con.execute(
            "SELECT batch_id, input_rows, accepted_rows, rejected_rows, duration_seconds, "
            "input_rows_per_sec, processed_rows_per_sec FROM lakehouse_streaming_batches "
            "ORDER BY rowid DESC LIMIT 12"
        ).fetchall()
    ]
    stream_runs = [
        dict(r)
        for r in con.execute(
            "SELECT stream_run_id, accepted_events, rejected_events, micro_batches_committed, "
            "java_rss_mb, python_rss_mb, kafka_container_mb FROM lakehouse_streaming_runs "
            "ORDER BY rowid DESC LIMIT 4"
        ).fetchall()
    ]
    ai_runs = [
        dict(r)
        for r in con.execute(
            "SELECT investigation_id, model_name, execution_duration, investigation_status "
            "FROM ai_investigations ORDER BY rowid DESC LIMIT 5"
        ).fetchall()
    ]
    ai_perf = [
        dict(r)
        for r in con.execute(
            "SELECT investigation_id, model_name, prompt_tokens_actual, generated_token_count, "
            "llm_generation_ms, tokens_per_second FROM ai_investigation_metrics "
            "ORDER BY rowid DESC LIMIT 3"
        ).fetchall()
    ]
    con.close()

    # 4. Lightweight sequential Ollama generation probe (ONLY after Spark JVM is shut down)
    ollama_probe: dict[str, Any] = {"available": False}
    try:
        client = OllamaClient(cfg.ai_config.ollama)
        st = client.check_status()
        if st.available and st.llm_installed:
            client_short = OllamaClient(
                cfg.ai_config.ollama.model_copy(update={"max_output_tokens": 64})
            )
            t0 = time.perf_counter()
            text, tel = client_short.chat_with_metrics(
                [
                    {"role": "system", "content": "Respond concisely in one sentence."},
                    {"role": "user", "content": "State what TraceGuard monitors."},
                ],
                verify_model=False,
            )
            ollama_probe = {
                "available": True,
                "model": cfg.ai_config.ollama.llm_model,
                "elapsed_seconds": round(time.perf_counter() - t0, 2),
                "response_chars": len(text),
                "telemetry": tel,
            }
    except Exception as exc:
        ollama_probe = {"available": False, "error": str(exc)}

    out = {
        "generated_at": datetime.now(UTC).isoformat(),
        "duckdb_batch_250k": {
            "orders": batch_res["orders_count"],
            "customers": batch_res["customers_count"],
            "rows_out": batch_res["duckdb_rows_out"],
            "cold_first_run_seconds": duck_cold_s,
            "trial_seconds": batch_res["duckdb_trial_seconds"],
            "median_seconds": batch_res["duckdb_median_seconds"],
            "p95_seconds": batch_res["duckdb_p95_s"],
            "throughput_rps": batch_res["duckdb_throughput_rps"],
            "output_kb": batch_res["duckdb_output_kb"],
        },
        "spark_batch_250k": {
            "orders": batch_res["orders_count"],
            "customers": batch_res["customers_count"],
            "rows_out": batch_res["spark_rows_out"],
            "session_init_seconds": batch_res["spark_session_init_seconds"],
            "cold_warmup_seconds": batch_res["spark_warmup_seconds"],
            "warm_trial_seconds": batch_res["spark_trial_seconds"],
            "median_seconds": batch_res["spark_median_seconds"],
            "p95_seconds": batch_res["spark_p95_s"],
            "throughput_rps": batch_res["spark_throughput_rps"],
            "output_kb": batch_res["spark_output_kb"],
            "memory_snapshot": batch_mem,
        },
        "kafka_publish": pub_res,
        "kafka_consume": con_res,
        "spark_streaming_and_iceberg": {
            "recent_batches": stream_batches,
            "recent_runs": stream_runs,
            "warehouse_size_mb": _dir_size_mb(paths.warehouse_dir),
            "checkpoints_size_mb": _dir_size_mb(paths.checkpoint_base_dir),
        },
        "rag_retrieval": rag_res,
        "local_llm_generation": {
            "short_probe": ollama_probe,
            "recorded_investigations": ai_runs,
            "recorded_metrics": ai_perf,
        },
        "recovery_execution": rec_res,
        "duckdb_version": duckdb.__version__,
        "disk_usage_mb": {
            "scale_250k_parquet_mb": _dir_size_mb(ds_dir),
            "lakehouse_warehouse_mb": _dir_size_mb(paths.warehouse_dir),
            "streaming_checkpoints_mb": _dir_size_mb(paths.checkpoint_base_dir),
            "metadata_db_mb": round(cfg.storage.metadata_db.stat().st_size / (1024**2), 3),
        },
    }
    report_file = paths.benchmark_reports_dir / "phase8_benchmarks.json"
    report_file.write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(f"SAVED_BENCHMARK_REPORT={report_file}")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
