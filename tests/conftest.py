"""Shared pytest fixtures creating isolated temporary TraceGuard workspaces."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from traceguard.config.loader import TraceGuardConfig, load_config


@pytest.fixture()
def isolated_workspace(tmp_path: Path) -> TraceGuardConfig:
    """Create an isolated TraceGuard project root with copied YAML configs."""
    repo_root = Path(__file__).resolve().parent.parent
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(repo_root / "config" / "pipelines.yaml", cfg_dir / "pipelines.yaml")
    shutil.copy2(repo_root / "config" / "quality_rules.yaml", cfg_dir / "quality_rules.yaml")
    shutil.copy2(
        repo_root / "config" / "anomaly_detection.yaml",
        cfg_dir / "anomaly_detection.yaml",
    )
    lineage_src = repo_root / "config" / "lineage.yaml"
    if lineage_src.is_file():
        shutil.copy2(lineage_src, cfg_dir / "lineage.yaml")
    ai_src = repo_root / "config" / "ai.yaml"
    if ai_src.is_file():
        shutil.copy2(ai_src, cfg_dir / "ai.yaml")
    stream_src = repo_root / "config" / "streaming.yaml"
    if stream_src.is_file():
        shutil.copy2(stream_src, cfg_dir / "streaming.yaml")
    spark_src = repo_root / "config" / "spark.yaml"
    if spark_src.is_file():
        shutil.copy2(spark_src, cfg_dir / "spark.yaml")

    cfg = load_config(tmp_path)
    cfg.storage.ensure_directories()
    return cfg


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Apply consistent unit/integration/spark/kafka_live/ollama_live/end_to_end markers."""
    for item in items:
        existing = {m.name for m in item.iter_markers()}
        fixtures = set(getattr(item, "fixturenames", ()))
        name = item.name.lower()

        if "optional_live_kafka" in name and "kafka_live" not in existing:
            item.add_marker(pytest.mark.kafka_live)
            existing.add("kafka_live")

        if "optional_live_ollama" in name and "ollama_live" not in existing:
            item.add_marker(pytest.mark.ollama_live)
            existing.add("ollama_live")

        if (
            fixtures & {"spark_lakehouse_env", "spark_streaming_env"}
            and "spark" not in existing
        ):
            item.add_marker(pytest.mark.spark)
            existing.add("spark")

        known = {"unit", "integration", "spark", "kafka_live", "ollama_live", "end_to_end"}
        if not (existing & known):
            if any(k in item.nodeid for k in ("test_generator", "test_quality_engine")):
                item.add_marker(pytest.mark.unit)
            else:
                item.add_marker(pytest.mark.integration)
