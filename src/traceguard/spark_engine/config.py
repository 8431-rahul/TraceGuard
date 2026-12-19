"""Resolved Spark & Apache Iceberg lakehouse configuration & table identifiers."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

from traceguard.config.loader import TraceGuardConfig

_SPARK_SEGMENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_spark_identifier(
    identifier: str,
    *,
    allow_dotted: bool = True,
    max_parts: int = 3,
) -> str:
    """Validate Spark/Iceberg catalog, namespace, or table identifiers against SQL injection."""
    cleaned = str(identifier or "").strip()
    parts = cleaned.split(".") if allow_dotted else [cleaned]
    if not cleaned or not (1 <= len(parts) <= max_parts):
        raise ValueError(f"Invalid Spark SQL identifier: '{identifier}'")
    for part in parts:
        if not _SPARK_SEGMENT_RE.match(part):
            raise ValueError(f"Invalid Spark SQL identifier: '{identifier}'")
    return cleaned

BARE_LOCAL_FS_CLASS = "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem"
ICEBERG_EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"

ICEBERG_TABLES: dict[str, dict[str, str]] = {
    "bronze.customers": {
        "fqn": "traceguard.bronze.customers",
        "namespace": "bronze",
        "short": "customers",
        "layer": "BRONZE",
    },
    "bronze.orders": {
        "fqn": "traceguard.bronze.orders",
        "namespace": "bronze",
        "short": "orders",
        "layer": "BRONZE",
    },
    "silver.customers": {
        "fqn": "traceguard.silver.customers",
        "namespace": "silver",
        "short": "customers",
        "layer": "SILVER",
    },
    "silver.orders": {
        "fqn": "traceguard.silver.orders",
        "namespace": "silver",
        "short": "orders",
        "layer": "SILVER",
    },
    "gold.daily_revenue": {
        "fqn": "traceguard.gold.daily_revenue",
        "namespace": "gold",
        "short": "daily_revenue",
        "layer": "GOLD",
    },
    "streaming.pipeline_events": {
        "fqn": "traceguard.streaming.pipeline_events",
        "namespace": "streaming",
        "short": "pipeline_events",
        "layer": "STREAMING",
    },
}

STREAMING_ICEBERG_TABLES: dict[str, dict[str, str]] = {
    "streaming.operational_events": {
        "fqn": "traceguard.streaming.operational_events",
        "namespace": "streaming",
        "short": "operational_events",
        "layer": "STREAMING",
    },
    "streaming.rejected_events": {
        "fqn": "traceguard.streaming.rejected_events",
        "namespace": "streaming",
        "short": "rejected_events",
        "layer": "STREAMING",
    },
    "streaming.pipeline_metrics_1m": {
        "fqn": "traceguard.streaming.pipeline_metrics_1m",
        "namespace": "streaming",
        "short": "pipeline_metrics_1m",
        "layer": "STREAMING",
    },
}

KAFKA_CONNECTOR_JARS: tuple[str, ...] = (
    "spark-sql-kafka-0-10_2.13-4.1.4.jar",
    "spark-token-provider-kafka-0-10_2.13-4.1.4.jar",
    "kafka-clients-3.9.1.jar",
    "commons-pool2-2.12.1.jar",
)


@dataclass(frozen=True)
class SparkResolvedPaths:
    """Exact resolved JAR, warehouse, checkpoint, & benchmark paths for Spark/Iceberg."""

    warehouse_dir: Path
    warehouse_uri: str
    iceberg_jar: Path
    bare_local_fs_jar: Path
    kafka_connector_jars: tuple[Path, ...]
    checkpoint_base_dir: Path
    quarantine_dir: Path
    benchmarks_data_dir: Path
    benchmark_reports_dir: Path


def resolve_cached_iceberg_jar() -> Path:
    """Locate the pre-cached Apache Iceberg 4.1_2.13:1.12.0 runtime JAR without downloading."""
    home = Path.home()
    jar_name = "org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar"
    candidates = [
        home / ".ivy2.5.2" / "jars" / jar_name,
        home / ".ivy2" / "jars" / jar_name,
    ]
    for cand in candidates:
        if cand.is_file():
            return cand
    return candidates[0]


def resolve_bare_fs_jar(project_root: Path) -> Path:
    """Locate pre-cached GlobalMentor BareLocalFileSystem 0.1.0 JAR inside project cache."""
    jar_rel = Path(".cache") / "spark-jars" / "hadoop-bare-naked-local-fs-0.1.0.jar"
    candidates = [
        project_root / jar_rel,
        Path(__file__).resolve().parents[3] / jar_rel,
    ]
    for cand in candidates:
        if cand.is_file():
            return cand
    return candidates[0]


def resolve_kafka_connector_jars(project_root: Path) -> tuple[Path, ...]:
    """Locate pre-cached Spark SQL Kafka 4.1.4 + Kafka 3.9.1 runtime JARs without downloading."""
    base_candidates = [
        project_root / ".cache" / "spark-jars",
        Path(__file__).resolve().parents[3] / ".cache" / "spark-jars",
    ]
    resolved: list[Path] = []
    for name in KAFKA_CONNECTOR_JARS:
        chosen: Path | None = None
        for root_dir in base_candidates:
            cand = root_dir / name
            if cand.is_file():
                chosen = cand
                break
        resolved.append(chosen or (base_candidates[0] / name))
    return tuple(resolved)


def resolve_spark_paths(config: TraceGuardConfig) -> SparkResolvedPaths:
    """Resolve lakehouse warehouse URI and pre-cached JAR paths without modifying disk."""
    wh_rel = Path(config.spark_config.iceberg.warehouse_dir)
    wh_dir = (wh_rel if wh_rel.is_absolute() else (config.project_root / wh_rel)).resolve()

    cp_rel = Path(config.spark_config.streaming.checkpoint_base_dir)
    cp_dir = (cp_rel if cp_rel.is_absolute() else (config.project_root / cp_rel)).resolve()

    bench_data_rel = Path(config.spark_config.scale_data.output_dir)
    bench_data_dir = (
        bench_data_rel
        if bench_data_rel.is_absolute()
        else (config.project_root / bench_data_rel)
    ).resolve()

    bench_rep_rel = Path(config.spark_config.benchmark.report_dir)
    bench_rep_dir = (
        bench_rep_rel
        if bench_rep_rel.is_absolute()
        else (config.project_root / bench_rep_rel)
    ).resolve()

    return SparkResolvedPaths(
        warehouse_dir=wh_dir,
        warehouse_uri=wh_dir.as_uri(),
        iceberg_jar=resolve_cached_iceberg_jar(),
        bare_local_fs_jar=resolve_bare_fs_jar(config.project_root),
        kafka_connector_jars=resolve_kafka_connector_jars(config.project_root),
        checkpoint_base_dir=cp_dir,
        quarantine_dir=(wh_dir.parent / "quarantine").resolve(),
        benchmarks_data_dir=bench_data_dir,
        benchmark_reports_dir=bench_rep_dir,
    )
