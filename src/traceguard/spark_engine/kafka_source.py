"""Kafka Structured Streaming source builder & connector diagnostics."""

from __future__ import annotations

import logging
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from traceguard.config.loader import TraceGuardConfig
from traceguard.spark_engine.config import resolve_spark_paths
from traceguard.spark_engine.runtime import inspect_spark_runtime_status
from traceguard.streaming.topics import TopicAdminService

logger = logging.getLogger("traceguard.spark_engine.kafka_source")


def verify_kafka_connector_loaded(spark: SparkSession) -> dict[str, Any]:
    """Confirm Spark SQL Kafka connector and Kafka 3.9.1 client classes load in the JVM."""
    jvm = spark.sparkContext._jvm
    classes = [
        "org.apache.spark.sql.kafka010.KafkaSourceProvider",
        "org.apache.kafka.clients.consumer.KafkaConsumer",
        "org.apache.commons.pool2.impl.GenericObjectPool",
    ]
    loaded: dict[str, bool] = {}
    for cls_name in classes:
        try:
            jvm.java.lang.Class.forName(cls_name)
            loaded[cls_name] = True
        except Exception:
            loaded[cls_name] = False
    all_loaded = all(loaded.values())
    return {
        "connector_loaded": all_loaded,
        "classes": loaded,
    }


def resolve_operational_topics(
    config: TraceGuardConfig,
    topics_override: list[str] | None = None,
) -> list[str]:
    """Return operational Kafka topics excluding the DLQ topic."""
    dlq_name = config.streaming_config.topics.dlq.name
    candidates = topics_override or list(config.spark_config.streaming.topics)
    selected = [t.strip() for t in candidates if t.strip() and t.strip() != dlq_name]
    if not selected:
        raise ValueError("No non-DLQ Kafka topics configured for Spark streaming ingestion.")
    if dlq_name in [t.strip() for t in (topics_override or [])]:
        raise ValueError(
            f"DLQ topic '{dlq_name}' must not be subscribed for ordinary operational ingestion."
        )
    return selected


def create_kafka_streaming_source(
    spark: SparkSession,
    config: TraceGuardConfig,
    *,
    topics: list[str] | None = None,
    starting_offsets: str | None = None,
    max_offsets_per_trigger: int | None = None,
    fail_on_data_loss: bool | None = None,
) -> tuple[DataFrame, dict[str, Any]]:
    """Create a bounded Spark Structured Streaming Kafka source DataFrame."""
    st_cfg = config.spark_config.streaming
    chosen_topics = resolve_operational_topics(config, topics)
    bootstrap = st_cfg.bootstrap_servers or config.streaming_config.kafka.bootstrap_servers
    offsets_mode = (starting_offsets or st_cfg.starting_offsets).strip()
    if offsets_mode not in {"latest", "earliest"} and not offsets_mode.startswith("{"):
        raise ValueError(
            f"Unsupported starting_offsets '{offsets_mode}'. "
            "Use 'latest', 'earliest', or per-partition JSON."
        )
    max_per_trigger = int(max_offsets_per_trigger or st_cfg.max_offsets_per_trigger)
    fail_loss = st_cfg.fail_on_data_loss if fail_on_data_loss is None else bool(fail_on_data_loss)
    if not fail_loss:
        logger.warning(
            "Explicit operator override: Spark Kafka failOnDataLoss=false for topics=%s; "
            "missing/expired Kafka offsets will NOT fail the streaming query.",
            chosen_topics,
        )

    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", ",".join(chosen_topics))
        .option("startingOffsets", offsets_mode)
        .option("maxOffsetsPerTrigger", str(max_per_trigger))
        .option("failOnDataLoss", str(fail_loss).lower())
        .option("groupIdPrefix", st_cfg.consumer_group_id)
        .option("includeHeaders", "true")
    )
    stream_df = reader.load()
    meta = {
        "bootstrap_servers": bootstrap,
        "topics": chosen_topics,
        "consumer_group_prefix": st_cfg.consumer_group_id,
        "starting_offsets": offsets_mode,
        "max_offsets_per_trigger": max_per_trigger,
        "fail_on_data_loss": fail_loss,
    }
    return stream_df, meta


def inspect_streaming_prerequisites(config: TraceGuardConfig) -> dict[str, Any]:
    """Inspect Spark connector JAR cache, broker status, & checkpoint directory without JVM."""
    rt = inspect_spark_runtime_status(config)
    paths = resolve_spark_paths(config)
    broker = TopicAdminService(config).get_broker_status()
    st_cfg = config.spark_config.streaming
    return {
        "spark_ready": rt["ready"],
        "streaming_jars_ready": rt["streaming_jars_ready"],
        "connector_coordinate": rt["kafka_connector_coordinate"],
        "connector_jars": rt["kafka_connector_jars"],
        "broker_online": broker.available,
        "broker_connection_state": broker.connection_state,
        "bootstrap_servers": broker.bootstrap_servers,
        "consumer_group_id": st_cfg.consumer_group_id,
        "topics": list(st_cfg.topics),
        "checkpoint_base_dir": str(paths.checkpoint_base_dir),
        "events_checkpoint_dir": str(paths.checkpoint_base_dir / "events"),
        "metrics_checkpoint_dir": str(paths.checkpoint_base_dir / "metrics_1m"),
    }
