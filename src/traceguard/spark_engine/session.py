"""Single-session SparkSession factory honoring verified Windows BareLocalFileSystem config."""

from __future__ import annotations

import logging
import os
import sys
from typing import Any

from pyspark.sql import SparkSession

from traceguard.config.loader import TraceGuardConfig
from traceguard.spark_engine.config import (
    BARE_LOCAL_FS_CLASS,
    ICEBERG_EXTENSIONS,
    SparkResolvedPaths,
    resolve_spark_paths,
)

logger = logging.getLogger("traceguard.spark_engine")


class SparkEnvironmentError(RuntimeError):
    """Raised when required local JARs or Java/Spark prerequisites are missing."""


def verify_selected_filesystem(spark: SparkSession, warehouse_uri: str) -> dict[str, Any]:
    """Confirm Hadoop actually selects ``BareLocalFileSystem`` for the ``file://`` URI."""
    jvm = spark.sparkContext._jvm
    loaded_cls = jvm.java.lang.Class.forName(BARE_LOCAL_FS_CLASS)
    hconf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(warehouse_uri), hconf)
    fs_class = fs.getClass().getName()
    raw_fs_class = (
        fs.getRawFileSystem().getClass().getName()
        if hasattr(fs, "getRawFileSystem")
        else fs_class
    )
    selected = "BareLocalFileSystem" in (fs_class + raw_fs_class)
    if not selected:
        raise SparkEnvironmentError(
            f"Expected {BARE_LOCAL_FS_CLASS} for '{warehouse_uri}', got '{fs_class}'."
        )
    return {
        "loaded_class": loaded_cls.getName(),
        "fs_class_for_file_scheme": fs_class,
        "raw_fs_class_for_file_scheme": raw_fs_class,
        "hadoop_version": jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
        "java_version": jvm.java.lang.System.getProperty("java.version"),
        "selected_bare_local_fs": selected,
    }


def get_or_create_spark_session(
    config: TraceGuardConfig,
    *,
    warehouse_override: str | None = None,
    app_name_suffix: str | None = None,
) -> tuple[SparkSession, SparkResolvedPaths, dict[str, Any]]:
    """Return active single-machine SparkSession configured for Iceberg HadoopCatalog."""
    paths = resolve_spark_paths(config)
    if not paths.iceberg_jar.is_file():
        raise SparkEnvironmentError(
            f"Pre-cached Iceberg runtime JAR not found at {paths.iceberg_jar}. "
            "Do not auto-download without verifying offline cache."
        )
    if not paths.bare_local_fs_jar.is_file():
        raise SparkEnvironmentError(
            f"Pre-cached BareLocalFileSystem JAR not found at {paths.bare_local_fs_jar}."
        )

    if warehouse_override:
        wh_path = paths.warehouse_dir.parent / warehouse_override
        wh_uri = wh_path.resolve().as_uri()
        wh_path.resolve().mkdir(parents=True, exist_ok=True)
    else:
        paths.warehouse_dir.mkdir(parents=True, exist_ok=True)
        wh_uri = paths.warehouse_uri

    # Pin PySpark worker interpreter to this .venv to bypass Windows python3 store alias
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    s_cfg = config.spark_config.spark
    i_cfg = config.spark_config.iceberg
    cat = i_cfg.catalog_name
    jar_entries = [str(paths.iceberg_jar), str(paths.bare_local_fs_jar)]
    for kjar in paths.kafka_connector_jars:
        if kjar.is_file():
            jar_entries.append(str(kjar))
    classpath = os.pathsep.join(jar_entries)
    broadcast_bytes = s_cfg.auto_broadcast_join_threshold_mb * 1024 * 1024
    app_name = f"{s_cfg.app_name}-{app_name_suffix}" if app_name_suffix else s_cfg.app_name

    # Check if an active SparkSession exists with a different warehouse URI
    existing = SparkSession.getActiveSession()
    if existing is not None:
        current_wh = existing.conf.get(f"spark.sql.catalog.{cat}.warehouse", "")
        if current_wh == wh_uri:
            fs_info = verify_selected_filesystem(existing, wh_uri)
            return existing, paths, fs_info
        existing.stop()

    builder = (
        SparkSession.builder.appName(app_name)
        .master(s_cfg.master)
        .config("spark.driver.memory", s_cfg.driver_memory)
        .config("spark.sql.shuffle.partitions", str(s_cfg.sql_shuffle_partitions))
        .config("spark.default.parallelism", str(s_cfg.default_parallelism))
        .config("spark.sql.adaptive.enabled", str(s_cfg.adaptive_enabled).lower())
        .config("spark.sql.autoBroadcastJoinThreshold", str(broadcast_bytes))
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.ui.enabled", str(s_cfg.ui_enabled).lower())
        .config("spark.sql.session.timeZone", s_cfg.timezone)
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.driver.extraClassPath", classpath)
        .config("spark.hadoop.fs.file.impl", BARE_LOCAL_FS_CLASS)
        .config(
            "spark.sql.streaming.checkpointFileManagerClass",
            "org.apache.spark.sql.execution.streaming.checkpointing."
            "FileSystemBasedCheckpointFileManager",
        )
        .config("spark.sql.extensions", ICEBERG_EXTENSIONS)
        .config(f"spark.sql.catalog.{cat}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cat}.type", i_cfg.catalog_type)
        .config(f"spark.sql.catalog.{cat}.warehouse", wh_uri)
        .config(f"spark.sql.catalog.{cat}.cache-enabled", "false")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(s_cfg.log_level)
    fs_info = verify_selected_filesystem(spark, wh_uri)
    return spark, paths, fs_info


def stop_active_spark_session() -> bool:
    """Shut down active SparkSession cleanly and release driver JVM resources."""
    active = SparkSession.getActiveSession()
    if active is not None:
        active.stop()
        return True
    return False
