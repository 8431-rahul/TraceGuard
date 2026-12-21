"""Phase 7B tests — Kafka -> Spark Structured Streaming -> Iceberg Lakehouse."""

from __future__ import annotations

import json
import shutil
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from streamlit.testing.v1 import AppTest
from typer.testing import CliRunner

from traceguard.cli import app as main_cli_app
from traceguard.config.loader import TraceGuardConfig, load_config
from traceguard.metadata.database import initialize_database
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.spark_engine.config import (
    KAFKA_CONNECTOR_JARS,
    STREAMING_ICEBERG_TABLES,
    SparkResolvedPaths,
)
from traceguard.spark_engine.iceberg_catalog import IcebergCatalogManager
from traceguard.spark_engine.kafka_source import (
    create_kafka_streaming_source,
    inspect_streaming_prerequisites,
    resolve_operational_topics,
    verify_kafka_connector_loaded,
)
from traceguard.spark_engine.session import get_or_create_spark_session, stop_active_spark_session
from traceguard.spark_engine.streaming_metrics import build_event_time_metrics_stream
from traceguard.spark_engine.streaming_parser import (
    parse_and_classify_kafka_record,
    parse_kafka_microbatch_records,
)
from traceguard.spark_engine.streaming_reliability import (
    inspect_checkpoint_directories,
    measure_streaming_memory_mb,
)
from traceguard.spark_engine.streaming_schema import (
    REJECTION_INVALID_EVENT_TYPE,
    REJECTION_INVALID_TIMESTAMP,
    REJECTION_MALFORMED_JSON,
    REJECTION_MISSING_REQUIRED_FIELD,
    REJECTION_PAYLOAD_VALIDATION_FAILED,
    REJECTION_UNSUPPORTED_EVENT_VERSION,
)
from traceguard.spark_engine.streaming_service import SparkStreamingService
from traceguard.spark_engine.streaming_writer import StreamingIcebergWriter
from traceguard.streaming.models import BrokerStatus, EventType, TraceGuardEvent
from traceguard.streaming.topics import is_broker_reachable

PROJECT_ROOT = Path(__file__).resolve().parents[1]
runner = CliRunner()


def _valid_event_json(
    *,
    event_id: str | None = None,
    event_type: EventType = EventType.PIPELINE_RUN_COMPLETED,
    event_ts: str | None = None,
    pipeline_name: str = "orders_ingestion",
    exec_prov: str = "OBSERVED_LOCAL_EXECUTION",
    biz_prov: str = "SYNTHETIC_DEMO",
) -> str:
    payload_map = {
        EventType.PIPELINE_RUN_STARTED: {"pipeline_name": pipeline_name},
        EventType.PIPELINE_RUN_COMPLETED: {
            "execution_status": "SUCCESS",
            "records_read": 100,
            "records_written": 100,
        },
        EventType.PIPELINE_RUN_FAILED: {"error_message": "Simulated test error"},
        EventType.QUALITY_CHECK_FAILED: {
            "dataset_name": "orders",
            "failed_checks": ["null_percentage"],
        },
        EventType.ANOMALY_DETECTED: {
            "anomaly_id": "anom-1",
            "detector_name": "isolation_forest",
            "severity": "HIGH",
        },
        EventType.RECOVERY_EXECUTION_COMPLETED: {
            "execution_id": "exec-1",
            "plan_id": "plan-1",
            "reconciliation_status": "VALIDATED",
        },
        EventType.RECOVERY_EXECUTION_FAILED: {"execution_id": "exec-2", "plan_id": "plan-2"},
    }
    ev = TraceGuardEvent(
        event_id=event_id or str(uuid.uuid4()),
        event_type=event_type,
        event_timestamp=event_ts or datetime.now(UTC).isoformat(),
        event_source="traceguard.test",
        traceguard_run_id="run-test-7b",
        pipeline_name=pipeline_name,
        incident_id="inc-test-7b",
        dataset_id="silver.orders",
        execution_provenance=exec_prov,
        business_data_provenance=biz_prov,
        correlation_id="corr-test-7b",
        payload=payload_map.get(event_type, {"pipeline_name": pipeline_name}),
    )
    return ev.model_dump_json()


def _init_isolated_cfg(tmp_path: Path) -> TraceGuardConfig:
    shutil.copytree(PROJECT_ROOT / "config", tmp_path / "config")
    cfg = load_config(tmp_path)
    cfg.storage.ensure_directories()
    initialize_database(cfg.storage.metadata_db)
    return cfg


# ==============================================================================
# PURE PYTHON PARSING, VALIDATION, CONFIG & CLI UNIT TESTS (FAST)
# ==============================================================================


def test_topic_subscription_and_dlq_exclusion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _init_isolated_cfg(tmp_path)
    topics = resolve_operational_topics(cfg)
    assert len(topics) == 6
    assert cfg.streaming_config.topics.dlq.name not in topics
    with pytest.raises(ValueError, match="DLQ"):
        resolve_operational_topics(cfg, [cfg.streaming_config.topics.dlq.name])

    mock_offline_broker = BrokerStatus(
        available=False,
        bootstrap_servers="127.0.0.1:9092",
        connection_state="OFFLINE",
        cluster_id=None,
        topics=[],
        consumer_groups=[],
        message="Mocked offline broker",
    )
    mock_runtime = {
        "ready": True,
        "streaming_jars_ready": True,
        "kafka_connector_coordinate": cfg.spark_config.streaming.connector_coordinate,
        "kafka_connector_jars": {name: True for name in KAFKA_CONNECTOR_JARS},
    }
    with (
        patch(
            "traceguard.spark_engine.kafka_source.inspect_spark_runtime_status",
            return_value=mock_runtime,
        ),
        patch(
            "traceguard.spark_engine.kafka_source.TopicAdminService.get_broker_status",
            return_value=mock_offline_broker,
        ),
    ):
        prereqs = inspect_streaming_prerequisites(cfg)

    assert prereqs["streaming_jars_ready"] is True
    assert prereqs["consumer_group_id"] == "traceguard-spark-iceberg"
    assert len(prereqs["topics"]) == 6
    assert cfg.streaming_config.topics.dlq.name not in prereqs["topics"]

    # Ensure real inspect_streaming_prerequisites still reports False when JARs are missing
    missing_paths = SparkResolvedPaths(
        warehouse_dir=(tmp_path / "data" / "lakehouse" / "warehouse").resolve(),
        warehouse_uri=(tmp_path / "data" / "lakehouse" / "warehouse").resolve().as_uri(),
        iceberg_jar=tmp_path / "missing" / "iceberg.jar",
        bare_local_fs_jar=tmp_path / "missing" / "bare.jar",
        kafka_connector_jars=tuple(tmp_path / "missing" / n for n in KAFKA_CONNECTOR_JARS),
        checkpoint_base_dir=(tmp_path / "data" / "lakehouse" / "checkpoints").resolve(),
        quarantine_dir=(tmp_path / "data" / "lakehouse" / "quarantine").resolve(),
        benchmarks_data_dir=(tmp_path / "data" / "spark_benchmarks").resolve(),
        benchmark_reports_dir=(tmp_path / "data" / "lakehouse" / "benchmarks").resolve(),
    )
    monkeypatch.setattr(
        "traceguard.spark_engine.runtime.resolve_spark_paths",
        lambda _c: missing_paths,
    )
    with patch(
        "traceguard.spark_engine.kafka_source.TopicAdminService.get_broker_status",
        return_value=mock_offline_broker,
    ):
        real_missing_prereqs = inspect_streaming_prerequisites(cfg)

    assert real_missing_prereqs["spark_ready"] is False
    assert real_missing_prereqs["streaming_jars_ready"] is False


def test_parser_accepts_valid_event_and_preserves_provenance_and_coords() -> None:
    eid = str(uuid.uuid4())
    raw = _valid_event_json(
        event_id=eid,
        exec_prov="OBSERVED_LOCAL_EXECUTION",
        biz_prov="SYNTHETIC_DEMO",
    )
    acc, rej = parse_and_classify_kafka_record(
        raw.encode("utf-8"),
        kafka_topic="traceguard.pipeline-events",
        kafka_partition=1,
        kafka_offset=42,
        kafka_timestamp=datetime.now(UTC),
        batch_id=7,
    )
    assert rej is None and acc is not None
    assert acc["event_id"] == eid
    assert acc["kafka_topic"] == "traceguard.pipeline-events"
    assert acc["kafka_partition"] == 1
    assert acc["kafka_offset"] == 42
    assert acc["stream_batch_id"] == 7
    assert acc["execution_provenance"] == "OBSERVED_LOCAL_EXECUTION"
    assert acc["business_data_provenance"] == "SYNTHETIC_DEMO"


def test_parser_rejects_malformed_missing_version_type_timestamp_and_pii() -> None:
    bad_cases = [
        (b"{not json", REJECTION_MALFORMED_JSON),
        (
            json.dumps({"event_id": str(uuid.uuid4()), "event_version": "9.9"}).encode(),
            REJECTION_UNSUPPORTED_EVENT_VERSION,
        ),
        (
            json.dumps(
                {
                    "event_id": str(uuid.uuid4()),
                    "event_version": "1.0",
                    "event_type": "NOT_A_REAL_TYPE",
                }
            ).encode(),
            REJECTION_INVALID_EVENT_TYPE,
        ),
        (
            json.dumps(
                {
                    "event_id": str(uuid.uuid4()),
                    "event_version": "1.0",
                    "event_type": "PIPELINE_RUN_STARTED",
                    "event_timestamp": "not-a-timestamp",
                }
            ).encode(),
            REJECTION_INVALID_TIMESTAMP,
        ),
        (
            json.dumps(
                {
                    "event_id": str(uuid.uuid4()),
                    "event_version": "1.0",
                    "event_type": "PIPELINE_RUN_STARTED",
                    "event_timestamp": datetime.now(UTC).isoformat(),
                    "event_source": "src",
                    "correlation_id": "c1",
                    "payload": {},
                }
            ).encode(),
            REJECTION_MISSING_REQUIRED_FIELD,
        ),
        (
            json.dumps(
                {
                    "event_id": str(uuid.uuid4()),
                    "event_version": "1.0",
                    "event_type": "PIPELINE_RUN_STARTED",
                    "event_timestamp": datetime.now(UTC).isoformat(),
                    "event_source": "src",
                    "correlation_id": "c1",
                    "payload": {"pipeline_name": "p1", "email": "alice@example.com"},
                }
            ).encode(),
            REJECTION_PAYLOAD_VALIDATION_FAILED,
        ),
    ]
    for idx, (raw, expected_reason) in enumerate(bad_cases):
        acc, rej = parse_and_classify_kafka_record(
            raw,
            kafka_topic="traceguard.pipeline-events",
            kafka_partition=0,
            kafka_offset=idx,
            batch_id=1,
        )
        assert acc is None and rej is not None
        assert rej["validation_failure_reason"] == expected_reason
        assert "alice@example.com" not in rej["redacted_message_excerpt"]


def test_microbatch_dedup_and_late_arrival_flagging() -> None:
    now = datetime.now(UTC)
    dup_id = str(uuid.uuid4())
    late_id = str(uuid.uuid4())
    rows = [
        {
            "topic": "traceguard.pipeline-events",
            "partition": 0,
            "offset": 1,
            "timestamp": now,
            "value": _valid_event_json(event_id=dup_id, event_ts=now.isoformat()).encode(),
        },
        {
            "topic": "traceguard.pipeline-events",
            "partition": 0,
            "offset": 2,
            "timestamp": now,
            "value": _valid_event_json(event_id=dup_id, event_ts=now.isoformat()).encode(),
        },
        {
            "topic": "traceguard.pipeline-events",
            "partition": 0,
            "offset": 3,
            "timestamp": now,
            "value": _valid_event_json(
                event_id=late_id,
                event_ts=(now - timedelta(minutes=25)).isoformat(),
            ).encode(),
        },
    ]
    accepted, rejected, stats, max_ts = parse_kafka_microbatch_records(
        rows, batch_id=1, watermark_delay_minutes=10
    )
    assert len(accepted) == 2
    assert len(rejected) == 0
    assert stats["intra_batch_duplicates"] == 1
    assert stats["late_rows"] == 1
    assert max_ts is not None
    late_rec = [r for r in accepted if r["event_id"] == late_id][0]
    assert late_rec["is_late_event"] is True


def test_cli_spark_streaming_offline_commands_and_dashboard_section_l(tmp_path: Path) -> None:
    cfg = _init_isolated_cfg(tmp_path)
    st_res = runner.invoke(
        main_cli_app, ["spark", "streaming", "status", "--project-root", str(tmp_path)]
    )
    assert st_res.exit_code == 0, st_res.output
    assert "Streaming JARs Ready" in st_res.output
    assert "traceguard-spark-iceberg" in st_res.output

    # Populate sample SQLite streaming metric & rejected row to test CLI metrics/rejected
    svc = SparkStreamingService(cfg)
    svc.repo.upsert_window_metrics(
        [
            {
                "window_start": "2026-12-18T00:00:00+00:00",
                "window_end": "2026-12-18T00:01:00+00:00",
                "pipeline_name": "orders_ingestion",
                "event_type": "PIPELINE_RUN_FAILED",
                "event_count": 3,
                "failure_count": 3,
                "quality_failure_count": 0,
                "anomaly_count": 0,
                "recovery_success_count": 0,
                "recovery_failure_count": 0,
                "late_event_count": 0,
            }
        ],
        snapshot_id="snap-test-1",
    )
    m_res = runner.invoke(
        main_cli_app, ["spark", "streaming", "metrics", "--project-root", str(tmp_path)]
    )
    assert m_res.exit_code == 0, m_res.output
    assert "orders_ingestion" in m_res.output

    # Test Dashboard Section L offline rendering without starting Spark
    stop_active_spark_session()
    app_path = str(PROJECT_ROOT / "src/traceguard/dashboard/app.py")
    at_off = AppTest.from_file(app_path, default_timeout=30)
    at_off.run()
    assert not at_off.exception
    assert any("L. Real-Time Lakehouse Operations" in h.value for h in at_off.header)
    assert SparkSession.getActiveSession() is None

    # Test Dashboard Section L online-broker mocked rendering
    mock_online = BrokerStatus(
        available=True,
        bootstrap_servers="127.0.0.1:9092",
        connection_state="ONLINE",
        cluster_id="mock-kraft-cluster",
        topics=[{"topic": "traceguard.pipeline-events", "partitions": 2, "error": None}],
        consumer_groups=[],
        message="Connected to mock KRaft broker",
    )
    with patch(
        "traceguard.streaming.topics.TopicAdminService.get_broker_status",
        return_value=mock_online,
    ):
        at_on = AppTest.from_file(app_path, default_timeout=30)
        at_on.run()
        assert not at_on.exception
        assert any("ONLINE" in m.value for m in at_on.metric)
        assert SparkSession.getActiveSession() is None


# ==============================================================================
# SPARK + ICEBERG STREAMING INTEGRATION FIXTURE (ISOLATED TMP_PATH WAREHOUSE)
# ==============================================================================


@pytest.fixture(scope="module")
def spark_streaming_env(tmp_path_factory: pytest.TempPathFactory):
    stop_active_spark_session()
    base = tmp_path_factory.mktemp("tg_phase7b_stream")
    cfg = _init_isolated_cfg(base)
    spark, paths, _ = get_or_create_spark_session(cfg, app_name_suffix="7btest")
    IcebergCatalogManager(spark, cfg).ensure_core_tables()
    yield cfg, spark, paths
    stop_active_spark_session()


def test_kafka_connector_classes_and_streaming_source_and_tables(spark_streaming_env) -> None:
    cfg, spark, _ = spark_streaming_env
    k_info = verify_kafka_connector_loaded(spark)
    assert k_info["connector_loaded"] is True

    # Confirm reserved Phase 7A table still exists untouched alongside Phase 7B tables
    cat = cfg.spark_config.iceberg.catalog_name
    for key in ("streaming.pipeline_events", *STREAMING_ICEBERG_TABLES.keys()):
        assert spark.catalog.tableExists(f"{cat}.{key}")

    stream_df, meta = create_kafka_streaming_source(spark, cfg, starting_offsets="latest")
    assert stream_df.isStreaming is True
    assert meta["consumer_group_prefix"] == "traceguard-spark-iceberg"
    assert meta["max_offsets_per_trigger"] == 200
    assert len(meta["topics"]) == 6


def test_idempotent_microbatch_merge_rejected_lineage_and_memory(spark_streaming_env) -> None:
    cfg, spark, _ = spark_streaming_env
    svc = SparkStreamingService(cfg)
    st_cfg = cfg.spark_config.streaming
    run_id = svc.repo.start_run(
        query_name=st_cfg.query_name_events,
        consumer_group_id=st_cfg.consumer_group_id,
        topics=st_cfg.topics,
        starting_offsets="earliest",
        checkpoint_path=str(cfg.project_root / st_cfg.checkpoint_base_dir / "events"),
    )
    now = datetime.now(UTC)
    ev1 = str(uuid.uuid4())
    ev2 = str(uuid.uuid4())
    raw_rows = [
        {
            "topic": "traceguard.pipeline-events",
            "partition": 0,
            "offset": 10,
            "timestamp": now,
            "value": _valid_event_json(event_id=ev1, event_ts=now.isoformat()).encode(),
        },
        {
            "topic": "traceguard.quality-events",
            "partition": 1,
            "offset": 20,
            "timestamp": now,
            "value": _valid_event_json(
                event_id=ev2,
                event_type=EventType.QUALITY_CHECK_FAILED,
                event_ts=now.isoformat(),
            ).encode(),
        },
        {
            "topic": "traceguard.pipeline-events",
            "partition": 0,
            "offset": 11,
            "timestamp": now,
            "value": b"{bad-json-here",
        },
    ]
    state = {
        "accepted_events": 0,
        "rejected_events": 0,
        "duplicate_events": 0,
        "late_events": 0,
        "micro_batches": 0,
        "max_event_ts": None,
    }
    res1 = svc.process_raw_microbatch(
        spark,
        raw_rows,
        batch_id=0,
        stream_run_id=run_id,
        topics=st_cfg.topics,
        consumer_group_id=st_cfg.consumer_group_id,
        query_name=st_cfg.query_name_events,
        checkpoint_path=str(cfg.project_root / st_cfg.checkpoint_base_dir / "events"),
        state=state,
    )
    assert res1["accepted_inserted"] == 2
    assert res1["rejected_inserted"] == 1
    assert res1["operational_snapshot_id"] is not None

    # Replay the exact same micro-batch (simulating crash before checkpoint commit) -> 0 new rows
    res_replay = svc.process_raw_microbatch(
        spark,
        raw_rows,
        batch_id=0,
        stream_run_id=run_id,
        topics=st_cfg.topics,
        consumer_group_id=st_cfg.consumer_group_id,
        query_name=st_cfg.query_name_events,
        checkpoint_path=str(cfg.project_root / st_cfg.checkpoint_base_dir / "events"),
        state=state,
    )
    assert res_replay["accepted_inserted"] == 0
    assert res_replay["rejected_inserted"] == 0
    assert res_replay["duplicates"] == 2

    cat = cfg.spark_config.iceberg.catalog_name
    op_cnt = spark.table(f"{cat}.{st_cfg.operational_events_table}").count()
    rej_cnt = spark.table(f"{cat}.{st_cfg.rejected_events_table}").count()
    assert op_cnt == 2
    assert rej_cnt == 1

    # Verify lineage registered Kafka EXTERNAL sources & Iceberg snapshot version
    lrepo = LineageMetadataRepository(cfg.storage.metadata_db)
    by_id = {d["dataset_id"]: d for d in lrepo.list_datasets()}
    assert "kafka.traceguard.pipeline-events" in by_id
    assert by_id["kafka.traceguard.pipeline-events"]["storage_layer"] == "EXTERNAL"
    op_ds_id = f"iceberg.{cat}.streaming.operational_events"
    assert op_ds_id in by_id
    vers = lrepo.list_dataset_versions(op_ds_id, limit=5)
    assert len(vers) >= 1 and str(vers[0]["content_fingerprint"]).startswith("iceberg_snapshot:")

    mem = measure_streaming_memory_mb(spark, cfg, include_docker_kafka=False)
    assert mem["python_rss_mb"] > 0.0
    assert mem["java_rss_mb"] > 0.0
    svc.repo.finish_run(
        run_id,
        status="COMPLETED",
        accepted_events=state["accepted_events"],
        rejected_events=state["rejected_events"],
        duplicate_events=state["duplicate_events"],
        late_events=state["late_events"],
        micro_batches_committed=state["micro_batches"],
        metrics_rows_written=0,
        java_rss_mb=mem["java_rss_mb"],
        python_rss_mb=mem["python_rss_mb"],
        kafka_container_mb=None,
    )


def test_real_spark_structured_streaming_checkpoint_recovery_and_1m_watermark(
    spark_streaming_env, tmp_path: Path
) -> None:
    """Exercise real Structured Streaming checkpoint restart, watermark, and Iceberg append."""
    cfg, spark, _ = spark_streaming_env
    st_cfg = cfg.spark_config.streaming
    input_dir = tmp_path / "mock_kafka_json_stream"
    cp_dir = tmp_path / "stream_checkpoint_recovery"
    input_dir.mkdir(parents=True, exist_ok=True)
    cp_dir.mkdir(parents=True, exist_ok=True)

    raw_schema = StructType(
        [
            StructField("topic", StringType(), True),
            StructField("partition", IntegerType(), True),
            StructField("offset", LongType(), True),
            StructField("timestamp", TimestampType(), True),
            StructField("value", StringType(), True),
        ]
    )

    t0 = datetime(2026, 12, 18, 12, 0, 0, tzinfo=UTC)
    ev_a = _valid_event_json(event_ts=t0.isoformat(), event_type=EventType.PIPELINE_RUN_FAILED)
    # Write batch 1 file
    (input_dir / "batch1.json").write_text(
        json.dumps(
            {
                "topic": "traceguard.pipeline-events",
                "partition": 0,
                "offset": 100,
                "timestamp": t0.isoformat(),
                "value": ev_a,
            }
        )
        + "\n",
        encoding="utf-8",
    )

    writer = StreamingIcebergWriter(spark, cfg)

    def _run_once(cp_subdir: Path, trigger_name: str) -> None:
        df = spark.readStream.schema(raw_schema).json(input_dir.as_uri())
        agg = build_event_time_metrics_stream(
            df.withColumn("value", F.col("value").cast("binary")), cfg
        )
        q = (
            agg.writeStream.queryName(trigger_name)
            .outputMode("append")
            .option("checkpointLocation", str(cp_subdir))
            .trigger(availableNow=True)
            .foreachBatch(lambda bdf, bid: writer.merge_window_metrics_df(bdf, batch_id=bid))
            .start()
        )
        q.awaitTermination(30)

    # First run opens window at 12:00 (watermark at 12:00 - 10m = 11:50 -> not finalized yet)
    _run_once(cp_dir, "test_metrics_restart_q")

    # Restart query using SAME checkpoint & emit event at 12:15 advancing watermark to 12:05
    ev_b = _valid_event_json(
        event_ts=(t0 + timedelta(minutes=15)).isoformat(),
        event_type=EventType.ANOMALY_DETECTED,
    )
    (input_dir / "batch2.json").write_text(
        json.dumps(
            {
                "topic": "traceguard.anomaly-events",
                "partition": 0,
                "offset": 101,
                "timestamp": (t0 + timedelta(minutes=15)).isoformat(),
                "value": ev_b,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    _run_once(cp_dir, "test_metrics_restart_q")

    # Spark append mode evicts finalized windows on the micro-batch AFTER watermark advances
    ev_c = _valid_event_json(
        event_ts=(t0 + timedelta(minutes=16)).isoformat(),
        event_type=EventType.PIPELINE_RUN_COMPLETED,
    )
    (input_dir / "batch3.json").write_text(
        json.dumps(
            {
                "topic": "traceguard.pipeline-events",
                "partition": 0,
                "offset": 102,
                "timestamp": (t0 + timedelta(minutes=16)).isoformat(),
                "value": ev_c,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    _run_once(cp_dir, "test_metrics_restart_q")

    # Restart a fourth time with no new data -> still no duplicate rows committed
    _run_once(cp_dir, "test_metrics_restart_q")

    cat = cfg.spark_config.iceberg.catalog_name
    metrics_rows = spark.table(f"{cat}.{st_cfg.pipeline_metrics_1m_table}").collect()
    assert len(metrics_rows) == 1
    assert int(metrics_rows[0]["event_count"]) == 1
    assert int(metrics_rows[0]["failure_count"]) == 1

    # Verify persistent checkpoint artifacts exist on disk
    cp_info = inspect_checkpoint_directories(cfg)
    assert cp_info["base_dir"]
    svc_cp = (cp_dir / "commits").is_dir() and (cp_dir / "offsets").is_dir()
    assert svc_cp is True


def test_fail_on_data_loss_default_override_warning_and_live_guard(
    spark_streaming_env, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    cfg, spark, _ = spark_streaming_env
    assert cfg.spark_config.streaming.fail_on_data_loss is True

    _, default_meta = create_kafka_streaming_source(spark, cfg)
    assert default_meta["fail_on_data_loss"] is True

    caplog.clear()
    with caplog.at_level("WARNING", logger="traceguard.spark_engine.kafka_source"):
        _, override_meta = create_kafka_streaming_source(spark, cfg, fail_on_data_loss=False)
    assert override_meta["fail_on_data_loss"] is False
    assert any("failOnDataLoss=false" in r.message for r in caplog.records)

    if is_broker_reachable(cfg):
        bad_offsets = json.dumps({"traceguard.pipeline-events": {"0": 999999999}})
        svc = SparkStreamingService(cfg)
        with pytest.raises(Exception):
            svc.run_streaming(
                topics=["traceguard.pipeline-events"],
                starting_offsets=bad_offsets,
                checkpoint_base_override=tmp_path / "fail_loss_cp",
                available_now=True,
                enable_metrics_query=False,
                fail_on_data_loss=True,
                duration_seconds=30,
                stop_after=False,
            )


def test_optional_live_kafka_spark_streaming_end_to_end(
    spark_streaming_env, tmp_path: Path
) -> None:
    cfg, _, _ = spark_streaming_env
    if not is_broker_reachable(cfg):
        pytest.skip("Optional live Kafka KRaft broker offline at 127.0.0.1:9092.")

    svc = SparkStreamingService(cfg)
    res = svc.run_live_integration_test(
        events=100,
        checkpoint_dir=tmp_path / "live_test_cp",
        stop_after=False,
    )
    assert res["published_valid_total"] == 113
    assert res["missing_published_event_ids"] == []
    assert res["run1"]["accepted_events"] == 100
    assert res["run1"]["rejected_events"] == 2
    assert res["run2_restart_recovery"]["accepted_events"] == 12
    assert res["run3_watermark_flush"]["accepted_events"] == 1
    assert res["run4_empty_restart"]["accepted_events"] == 0
    assert res["iceberg_total_final"] >= 113
    assert res["iceberg_late_events_flagged"] >= 2
    assert res["iceberg_metrics_1m_rows"] >= 1
    assert res["zero_duplicates_verified"] is True
