"""Non-invasive Java, PySpark, Iceberg JAR, & BareLocalFileSystem runtime validation."""

from __future__ import annotations

import importlib.metadata
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.spark_engine.config import BARE_LOCAL_FS_CLASS, resolve_spark_paths


def check_java_runtime(min_version: int = 17) -> dict[str, Any]:
    """Inspect JAVA_HOME and ``java -version`` without starting a Spark JVM."""
    java_home = os.environ.get("JAVA_HOME") or ""
    exe = "java"
    if java_home:
        cand = Path(java_home) / "bin" / ("java.exe" if os.name == "nt" else "java")
        if cand.is_file():
            exe = str(cand)
    try:
        proc = subprocess.run(
            [exe, "-version"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        raw = (proc.stderr or proc.stdout or "").strip()
        m = re.search(r'version\s+"(\d+)(?:\.(\d+))?[^"]*"', raw)
        major = int(m.group(1)) if m else 0
        if major == 1 and m and m.group(2):
            major = int(m.group(2))
        ok = proc.returncode == 0 and major >= min_version
        return {
            "available": ok,
            "java_home": java_home or None,
            "major_version": major or None,
            "raw_version": raw.splitlines()[0] if raw else None,
            "error": None if ok else f"Java {min_version}+ required, found major={major}",
        }
    except Exception as exc:
        return {
            "available": False,
            "java_home": java_home or None,
            "major_version": None,
            "raw_version": None,
            "error": str(exc),
        }


def inspect_spark_runtime_status(config: TraceGuardConfig) -> dict[str, Any]:
    """Check Python, PySpark, Java, & cached JAR readiness safely without starting Spark."""
    s_cfg = config.spark_config.spark
    i_cfg = config.spark_config.iceberg
    paths = resolve_spark_paths(config)

    try:
        pyspark_ver = importlib.metadata.version("pyspark")
    except importlib.metadata.PackageNotFoundError:
        pyspark_ver = None

    try:
        py4j_ver = importlib.metadata.version("py4j")
    except importlib.metadata.PackageNotFoundError:
        py4j_ver = None

    java_info = check_java_runtime(s_cfg.java_min_version)
    iceberg_ok = paths.iceberg_jar.is_file()
    bare_ok = paths.bare_local_fs_jar.is_file()
    kafka_jars_status = {j.name: j.is_file() for j in paths.kafka_connector_jars}
    kafka_jars_ok = all(kafka_jars_status.values())
    ready = bool(pyspark_ver and java_info["available"] and iceberg_ok and bare_ok)

    missing_items: list[str] = []
    if not pyspark_ver:
        missing_items.append("pyspark package missing in .venv")
    if not java_info["available"]:
        missing_items.append(f"Java {s_cfg.java_min_version}+ unavailable")
    if not iceberg_ok:
        missing_items.append(f"Missing Iceberg runtime JAR: {paths.iceberg_jar}")
    if not bare_ok:
        missing_items.append(f"Missing BareLocalFileSystem JAR: {paths.bare_local_fs_jar}")
    for jname, exists in kafka_jars_status.items():
        if not exists:
            missing_items.append(f"Missing Kafka connector JAR: {jname}")

    return {
        "ready": ready,
        "streaming_jars_ready": bool(ready and kafka_jars_ok),
        "kafka_connector_coordinate": config.spark_config.streaming.connector_coordinate,
        "kafka_connector_jars": kafka_jars_status,
        "execution_mode_description": "Single-machine Spark local mode (not a multi-node cluster)",
        "python_version": sys.version.split()[0],
        "python_executable": sys.executable,
        "pyspark_version": pyspark_ver,
        "py4j_version": py4j_ver,
        "configured_spark_version": s_cfg.spark_version,
        "iceberg_version": i_cfg.iceberg_version,
        "iceberg_coordinate": i_cfg.runtime_coordinate,
        "java": java_info,
        "master": s_cfg.master,
        "driver_memory": s_cfg.driver_memory,
        "shuffle_partitions": s_cfg.sql_shuffle_partitions,
        "default_parallelism": s_cfg.default_parallelism,
        "adaptive_enabled": s_cfg.adaptive_enabled,
        "catalog_name": i_cfg.catalog_name,
        "catalog_type": i_cfg.catalog_type,
        "filesystem_impl": BARE_LOCAL_FS_CLASS,
        "warehouse_dir": str(paths.warehouse_dir),
        "warehouse_uri": paths.warehouse_uri,
        "iceberg_jar_path": str(paths.iceberg_jar),
        "iceberg_jar_exists": iceberg_ok,
        "bare_local_fs_jar_path": str(paths.bare_local_fs_jar),
        "bare_local_fs_jar_exists": bare_ok,
        "missing_prerequisites": missing_items,
    }
