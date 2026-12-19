"""Phase 7A Apache Spark 4.1.4 & Apache Iceberg 1.12.0 Lakehouse engine."""

from traceguard.spark_engine.config import (
    ICEBERG_TABLES,
    STREAMING_ICEBERG_TABLES,
    resolve_spark_paths,
)
from traceguard.spark_engine.runtime import check_java_runtime, inspect_spark_runtime_status
from traceguard.spark_engine.service import SparkLakehouseService
from traceguard.spark_engine.session import (
    SparkEnvironmentError,
    get_or_create_spark_session,
    stop_active_spark_session,
)
from traceguard.spark_engine.streaming_service import SparkStreamingService

__all__ = [
    "ICEBERG_TABLES",
    "STREAMING_ICEBERG_TABLES",
    "SparkEnvironmentError",
    "SparkLakehouseService",
    "SparkStreamingService",
    "check_java_runtime",
    "get_or_create_spark_session",
    "inspect_spark_runtime_status",
    "resolve_spark_paths",
    "stop_active_spark_session",
]
