"""Phase 8G — Unified System Health Checks tests."""

from __future__ import annotations

import shutil
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

from traceguard.cli import app as cli_app
from traceguard.config.loader import load_config
from traceguard.metadata.database import initialize_database
from traceguard.monitoring.health import HealthStatus, collect_system_health

PROJECT_ROOT = Path(__file__).resolve().parents[1]
runner = CliRunner()


@pytest.mark.unit
def test_unified_health_checks_cover_all_14_components_and_disk_warning(tmp_path: Path) -> None:
    """Health monitor checks all 14 subsystems cleanly without starting Spark/Kafka/Ollama."""
    shutil.copytree(PROJECT_ROOT / "config", tmp_path / "config")
    cfg = load_config(tmp_path)
    cfg.storage.ensure_directories()
    initialize_database(cfg.storage.metadata_db)

    # Mock unreachable Kafka and unreachable Ollama so test runs deterministically offline
    cfg.streaming_config.kafka.bootstrap_servers = "127.0.0.1:19098"
    cfg.streaming_config.kafka.broker_probe_timeout_ms = 100
    with patch(
        "traceguard.monitoring.health.OllamaClient.check_status",
        side_effect=RuntimeError("Offline"),
    ):
        report = collect_system_health(cfg, min_free_gb_warning=0.01)

    assert len(report.components) == 14
    by_name = {c.component: c for c in report.components}
    expected = {
        "sqlite_metadata",
        "duckdb_engine",
        "spark_runtime",
        "iceberg_catalog",
        "kafka_broker",
        "kafka_outbox",
        "kafka_consumer",
        "spark_streaming_query",
        "checkpoint_paths",
        "ollama_service",
        "embedding_model",
        "llm_model",
        "recovery_engine",
        "storage_availability",
    }
    assert set(by_name.keys()) == expected
    assert by_name["sqlite_metadata"].status == HealthStatus.HEALTHY
    assert by_name["duckdb_engine"].status == HealthStatus.HEALTHY
    assert by_name["recovery_engine"].status == HealthStatus.HEALTHY
    assert by_name["kafka_broker"].status == HealthStatus.OFFLINE
    assert by_name["ollama_service"].status == HealthStatus.OFFLINE

    # Verify low-disk threshold triggers DEGRADED warning cleanly
    with (
        patch(
            "traceguard.monitoring.health.shutil.disk_usage",
            return_value=SimpleNamespace(total=100 * 1024**3, used=99 * 1024**3, free=1 * 1024**3),
        ),
        patch(
            "traceguard.monitoring.health.OllamaClient.check_status",
            side_effect=RuntimeError("Offline"),
        ),
    ):
        low_disk = collect_system_health(cfg, min_free_gb_warning=5.0)
    disk_c = next(c for c in low_disk.components if c.component == "storage_availability")
    assert disk_c.status == HealthStatus.DEGRADED
    assert "LOW DISK SPACE WARNING" in disk_c.summary


@pytest.mark.unit
def test_cli_health_json_command(tmp_path: Path) -> None:
    shutil.copytree(PROJECT_ROOT / "config", tmp_path / "config")
    cfg = load_config(tmp_path)
    cfg.storage.ensure_directories()
    initialize_database(cfg.storage.metadata_db)

    res = runner.invoke(cli_app, ["health", "--project-root", str(tmp_path), "--json"])
    assert res.exit_code == 0, res.output
    assert '"components"' in res.output
