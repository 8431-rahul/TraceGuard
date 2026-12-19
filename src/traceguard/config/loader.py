"""YAML configuration loader with graceful error handling."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import yaml
from pydantic import BaseModel, ValidationError

from traceguard.config.models import (
    AIFileConfig,
    AnomalyDetectionConfig,
    LineageFileConfig,
    PipelinesFileConfig,
    QualityRulesFileConfig,
    SparkFileConfig,
    StreamingFileConfig,
)
from traceguard.storage.paths import StoragePaths, find_project_root


class ConfigurationError(RuntimeError):
    """Raised when configuration files are missing, malformed, or invalid."""


@dataclass(frozen=True)
class TraceGuardConfig:
    """Bundle of validated pipeline config, quality rules, and resolved paths."""

    project_root: Path
    pipelines_config: PipelinesFileConfig
    quality_config: QualityRulesFileConfig
    storage: StoragePaths
    anomaly_config: AnomalyDetectionConfig = field(default_factory=AnomalyDetectionConfig)
    lineage_config: LineageFileConfig = field(default_factory=LineageFileConfig)
    ai_config: AIFileConfig = field(default_factory=AIFileConfig)
    streaming_config: StreamingFileConfig = field(default_factory=StreamingFileConfig)
    spark_config: SparkFileConfig = field(default_factory=SparkFileConfig)


def _load_yaml_model[ModelT: BaseModel](path: Path, model_cls: type[ModelT]) -> ModelT:
    if not path.is_file():
        raise ConfigurationError(f"Configuration file not found: {path}")
    try:
        raw_text = path.read_text(encoding="utf-8")
        data = yaml.safe_load(raw_text)
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigurationError(f"Failed to parse YAML file {path}: {exc}") from exc

    if not isinstance(data, dict):
        raise ConfigurationError(f"Configuration file {path} must define a YAML mapping.")

    try:
        return model_cls.model_validate(data)
    except ValidationError as exc:
        raise ConfigurationError(f"Invalid configuration in {path}: {exc}") from exc


def load_config(
    project_root: Path | None = None,
    *,
    pipelines_path: Path | None = None,
    quality_rules_path: Path | None = None,
    anomaly_path: Path | None = None,
    lineage_path: Path | None = None,
    ai_path: Path | None = None,
    streaming_path: Path | None = None,
    spark_path: Path | None = None,
) -> TraceGuardConfig:
    """Load and validate TraceGuard YAML configurations and storage paths."""
    root = (project_root or find_project_root()).resolve()
    pipelines_file = pipelines_path or (root / "config" / "pipelines.yaml")
    quality_file = quality_rules_path or (root / "config" / "quality_rules.yaml")
    anomaly_file = anomaly_path or (root / "config" / "anomaly_detection.yaml")
    lineage_file = lineage_path or (root / "config" / "lineage.yaml")
    ai_file = ai_path or (root / "config" / "ai.yaml")
    streaming_file = streaming_path or (root / "config" / "streaming.yaml")
    spark_file = spark_path or (root / "config" / "spark.yaml")

    pipelines_cfg = _load_yaml_model(pipelines_file, PipelinesFileConfig)
    quality_cfg = _load_yaml_model(quality_file, QualityRulesFileConfig)
    anomaly_cfg = (
        _load_yaml_model(anomaly_file, AnomalyDetectionConfig)
        if (anomaly_path is not None or anomaly_file.is_file())
        else AnomalyDetectionConfig()
    )
    lineage_cfg = (
        _load_yaml_model(lineage_file, LineageFileConfig)
        if (lineage_path is not None or lineage_file.is_file())
        else LineageFileConfig()
    )
    ai_cfg = (
        _load_yaml_model(ai_file, AIFileConfig)
        if (ai_path is not None or ai_file.is_file())
        else AIFileConfig()
    )
    streaming_cfg = (
        _load_yaml_model(streaming_file, StreamingFileConfig)
        if (streaming_path is not None or streaming_file.is_file())
        else StreamingFileConfig()
    )
    spark_cfg = (
        _load_yaml_model(spark_file, SparkFileConfig)
        if (spark_path is not None or spark_file.is_file())
        else SparkFileConfig()
    )
    if lineage_cfg.pipelines:
        unknown_pipes = set(lineage_cfg.pipelines.keys()) - set(pipelines_cfg.pipelines.keys())
        if unknown_pipes:
            raise ConfigurationError(
                f"Invalid configuration in {lineage_file}: unknown pipelines "
                f"{sorted(unknown_pipes)} not present in {pipelines_file}."
            )

    storage = StoragePaths.from_root(
        root,
        raw_dir=pipelines_cfg.storage.raw_dir,
        staging_dir=pipelines_cfg.storage.staging_dir,
        bronze_dir=pipelines_cfg.storage.bronze_dir,
        silver_dir=pipelines_cfg.storage.silver_dir,
        gold_dir=pipelines_cfg.storage.gold_dir,
        quarantine_dir=pipelines_cfg.storage.quarantine_dir,
        metadata_db=pipelines_cfg.storage.metadata_db,
        logs_dir=pipelines_cfg.storage.logs_dir,
        models_dir=pipelines_cfg.storage.models_dir,
        lineage_events_dir=pipelines_cfg.storage.lineage_events_dir,
        recovery_dir=pipelines_cfg.storage.recovery_dir,
    )
    return TraceGuardConfig(
        project_root=root,
        pipelines_config=pipelines_cfg,
        quality_config=quality_cfg,
        storage=storage,
        anomaly_config=anomaly_cfg,
        lineage_config=lineage_cfg,
        ai_config=ai_cfg,
        streaming_config=streaming_cfg,
        spark_config=spark_cfg,
    )
