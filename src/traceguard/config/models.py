"""Pydantic configuration schemas for pipelines, storage, and quality rules."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, Field, model_validator


class StorageConfig(BaseModel):
    """Relative directory and database locations for TraceGuard."""

    raw_dir: str = "data/raw"
    staging_dir: str = "data/staging"
    bronze_dir: str = "data/bronze"
    silver_dir: str = "data/silver"
    gold_dir: str = "data/gold"
    quarantine_dir: str = "data/quarantine"
    metadata_db: str = "data/metadata/traceguard.db"
    logs_dir: str = "logs"
    models_dir: str = "models/anomaly_detection"
    lineage_events_dir: str = "data/metadata/lineage_events"
    recovery_dir: str = "data/recovery"


class GeneratorConfig(BaseModel):
    """Default synthetic e-commerce dataset generation parameters."""

    default_seed: int = 42
    default_days: int = Field(default=30, ge=1, le=3650)
    num_customers: int = Field(default=5000, ge=1)
    num_orders: int = Field(default=30000, ge=1)


class PipelineConfig(BaseModel):
    """Definition of a single data pipeline and its upstream dependencies."""

    description: str
    dataset_name: str
    source_file: str | None = None
    bronze_file: str | None = None
    silver_file: str | None = None
    quarantine_file: str | None = None
    gold_file: str | None = None
    depends_on: list[str] = Field(default_factory=list)


class PipelinesFileConfig(BaseModel):
    """Top-level configuration parsed from ``config/pipelines.yaml``."""

    storage: StorageConfig = Field(default_factory=StorageConfig)
    generator: GeneratorConfig = Field(default_factory=GeneratorConfig)
    pipelines: dict[str, PipelineConfig]


class ThresholdConfig(BaseModel):
    """Percentage-based warning and failure thresholds."""

    warning_pct: float = Field(default=1.0, ge=0.0, le=100.0)
    fail_pct: float = Field(default=5.0, ge=0.0, le=100.0)

    @model_validator(mode="after")
    def validate_order(self) -> ThresholdConfig:
        if self.fail_pct < self.warning_pct:
            raise ValueError("fail_pct must be greater than or equal to warning_pct")
        return self


class RecordCountRule(BaseModel):
    """Minimum expected record count thresholds."""

    warning_min: int = Field(default=1, ge=0)
    fail_min: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def validate_order(self) -> RecordCountRule:
        if self.warning_min < self.fail_min:
            raise ValueError("warning_min must be greater than or equal to fail_min")
        return self


class NumericRangeRule(BaseModel):
    """Allowed numeric bounds and outlier percentage tolerances."""

    min: float | None = None
    max: float | None = None
    warning_outlier_pct: float = Field(default=0.5, ge=0.0, le=100.0)
    fail_outlier_pct: float = Field(default=2.0, ge=0.0, le=100.0)

    @model_validator(mode="after")
    def validate_bounds(self) -> NumericRangeRule:
        if self.min is not None and self.max is not None and self.max < self.min:
            raise ValueError("max must be greater than or equal to min")
        if self.fail_outlier_pct < self.warning_outlier_pct:
            raise ValueError("fail_outlier_pct must be >= warning_outlier_pct")
        return self


class DatasetQualityRules(BaseModel):
    """Configurable data quality rules for a single dataset."""

    strict_schema: bool = True
    expected_schema: dict[str, str]
    required_columns: list[str]
    unique_key: str | None = None
    non_null_columns: list[str] = Field(default_factory=list)
    null_thresholds: ThresholdConfig = Field(default_factory=ThresholdConfig)
    duplicate_thresholds: ThresholdConfig = Field(default_factory=ThresholdConfig)
    record_count: RecordCountRule = Field(default_factory=RecordCountRule)
    numeric_ranges: dict[str, NumericRangeRule] = Field(default_factory=dict)


class QualityRulesFileConfig(BaseModel):
    """Top-level configuration parsed from ``config/quality_rules.yaml``."""

    datasets: dict[str, DatasetQualityRules]


class SimulationSettings(BaseModel):
    """Configuration for historical telemetry simulation and chronological splits."""

    default_days: int = Field(default=365, ge=30, le=3650)
    default_seed: int = 42
    train_ratio: float = Field(default=0.60, gt=0.1, lt=0.9)
    calibration_ratio: float = Field(default=0.20, ge=0.05, lt=0.5)
    holdout_ratio: float = Field(default=0.20, ge=0.05, lt=0.5)

    @model_validator(mode="after")
    def validate_split_sum(self) -> SimulationSettings:
        total = round(self.train_ratio + self.calibration_ratio + self.holdout_ratio, 6)
        if abs(total - 1.0) > 1e-4:
            raise ValueError("train_ratio + calibration_ratio + holdout_ratio must equal 1.0")
        return self


class TrainingSettings(BaseModel):
    """Global training safeguards, live baseline minimums, and versioning configuration."""

    min_normal_observations: int = Field(default=30, ge=5)
    min_calibration_observations: int = Field(default=30, ge=5)
    minimum_live_baseline_observations: int = Field(default=30, ge=5)
    random_state: int = 42
    model_version_prefix: str = "v2.1"


class EnabledDetectorsConfig(BaseModel):
    """Toggle switches for Phase 2 anomaly detectors."""

    isolation_forest_enabled: bool = True
    statistical_enabled: bool = True
    business_metrics_enabled: bool = True


class DetectorOperationalStatus(StrEnum):
    """Governance lifecycle state controlling scoring and incident creation."""

    ACTIVE = "ACTIVE"
    ADVISORY_ONLY = "ADVISORY_ONLY"
    DISABLED = "DISABLED"


class ExecutionProvenance(StrEnum):
    """Provenance of pipeline execution telemetry observations."""

    SIMULATED_TELEMETRY = "SIMULATED_TELEMETRY"
    OBSERVED_LOCAL_EXECUTION = "OBSERVED_LOCAL_EXECUTION"
    PRODUCTION_EXECUTION = "PRODUCTION_EXECUTION"


class BusinessDataProvenance(StrEnum):
    """Provenance of the underlying business dataset being processed."""

    SYNTHETIC_DEMO = "SYNTHETIC_DEMO"
    PUBLIC_DATA = "PUBLIC_DATA"
    PRODUCTION_DATA = "PRODUCTION_DATA"


class GovernanceConfig(BaseModel):
    """Configurable per-pipeline detector governance policies and FP targets."""

    target_false_positive_rate: float = Field(default=0.05, gt=0.0, lt=0.5)
    default_status: DetectorOperationalStatus = DetectorOperationalStatus.ADVISORY_ONLY
    policies: dict[str, dict[str, DetectorOperationalStatus]] = Field(
        default_factory=lambda: {
            "customers_ingestion": {
                "isolation_forest": DetectorOperationalStatus.ACTIVE,
                "statistical_robust_z": DetectorOperationalStatus.ADVISORY_ONLY,
            },
            "orders_ingestion": {
                "isolation_forest": DetectorOperationalStatus.ACTIVE,
                "statistical_robust_z": DetectorOperationalStatus.ACTIVE,
            },
            "daily_revenue_mart": {
                "isolation_forest": DetectorOperationalStatus.ACTIVE,
                "statistical_robust_z": DetectorOperationalStatus.ADVISORY_ONLY,
                "business_metrics_robust_z": DetectorOperationalStatus.ACTIVE,
            },
        }
    )


class ProvenanceConfig(BaseModel):
    """Separate provenance labels for local execution telemetry and business data."""

    execution_observation_provenance: ExecutionProvenance = (
        ExecutionProvenance.OBSERVED_LOCAL_EXECUTION
    )
    business_data_provenance: BusinessDataProvenance = BusinessDataProvenance.SYNTHETIC_DEMO

    @model_validator(mode="after")
    def prevent_auto_production_on_local_synthetic(self) -> ProvenanceConfig:
        if (
            self.execution_observation_provenance == ExecutionProvenance.OBSERVED_LOCAL_EXECUTION
            and self.business_data_provenance == BusinessDataProvenance.PRODUCTION_DATA
        ):
            raise ValueError(
                "OBSERVED_LOCAL_EXECUTION cannot automatically classify demo/local data as "
                "PRODUCTION_DATA."
            )
        return self


class IsolationForestSettings(BaseModel):
    """Hyperparameters and threshold calibration for Isolation Forest."""

    n_estimators: int = Field(default=200, ge=10, le=1000)
    max_samples: str | int | float = "auto"
    contamination: str | float = "auto"
    false_positive_target: float = Field(default=0.05, gt=0.0, lt=0.5)
    calibration_quantile: float = Field(default=0.05, gt=0.0, lt=0.5)
    random_state: int = 42


class StatisticalDetectorSettings(BaseModel):
    """Rolling robust statistical anomaly detector settings."""

    window_size: int = Field(default=28, ge=3)
    min_observations: int = Field(default=14, ge=3)
    min_weekday_observations: int = Field(default=4, ge=2)
    weekday_aware: bool = True
    consecutive_anomaly_window: int = Field(default=2, ge=1)
    robust_z_threshold: float = Field(default=3.5, gt=0.5)
    zero_mad_std_floor: float = Field(default=1e-6, gt=0.0)
    relative_tolerance_pct: float = Field(default=6.0, ge=0.0)
    monitored_metrics: list[str] = Field(
        default_factory=lambda: [
            "execution_duration_seconds",
            "records_read",
            "records_written",
            "null_percentage",
            "duplicate_percentage",
            "records_per_second",
            "output_input_ratio",
        ]
    )


class BusinessMetricsDetectorSettings(BaseModel):
    """Rolling robust statistical settings for Gold daily business metrics."""

    window_size: int = Field(default=28, ge=3)
    min_observations: int = Field(default=14, ge=3)
    min_weekday_observations: int = Field(default=4, ge=2)
    weekday_aware: bool = True
    robust_z_threshold: float = Field(default=3.25, gt=0.5)
    relative_tolerance_pct: float = Field(default=8.0, ge=0.0)
    timezone_name: str = "UTC"
    min_complete_day_coverage_hours: float = Field(default=18.0, ge=1.0, le=24.0)
    min_complete_day_max_hour_utc: int = Field(default=21, ge=0, le=23)
    monitored_metrics: list[str] = Field(
        default_factory=lambda: [
            "total_revenue",
            "total_orders",
            "average_order_value",
            "failed_orders",
            "revenue_change_percentage",
            "order_volume_change_percentage",
        ]
    )


class SeverityThresholdsConfig(BaseModel):
    """Normalized ratio boundaries for mapping anomaly magnitudes to severities."""

    low_max_ratio: float = Field(default=1.25, gt=1.0)
    medium_max_ratio: float = Field(default=1.75, gt=1.0)
    high_max_ratio: float = Field(default=2.50, gt=1.0)
    incident_min_severity: str = "MEDIUM"

    @model_validator(mode="after")
    def validate_thresholds(self) -> SeverityThresholdsConfig:
        if not (self.low_max_ratio <= self.medium_max_ratio <= self.high_max_ratio):
            raise ValueError("Severity ratio thresholds must be non-decreasing.")
        if self.incident_min_severity not in {"LOW", "MEDIUM", "HIGH", "CRITICAL"}:
            raise ValueError("incident_min_severity must be LOW, MEDIUM, HIGH, or CRITICAL.")
        return self


class FeatureDefinitionsConfig(BaseModel):
    """Feature selection configuration per pipeline and rolling baseline window."""

    rolling_baseline_window: int = Field(default=14, ge=2)
    default_operational: list[str] = Field(
        default_factory=lambda: [
            "log_records_read",
            "log_records_written",
            "log_execution_duration",
            "log_invalid_records",
            "null_percentage",
            "duplicate_percentage",
            "records_per_second",
            "output_input_ratio",
            "quality_failure_count",
            "records_read_change_percentage",
            "execution_duration_change_percentage",
            "schema_change_indicator",
        ]
    )
    per_pipeline: dict[str, list[str]] = Field(default_factory=dict)


class AnomalyDetectionConfig(BaseModel):
    """Top-level configuration parsed from ``config/anomaly_detection.yaml``."""

    simulation: SimulationSettings = Field(default_factory=SimulationSettings)
    training: TrainingSettings = Field(default_factory=TrainingSettings)
    detectors: EnabledDetectorsConfig = Field(default_factory=EnabledDetectorsConfig)
    governance: GovernanceConfig = Field(default_factory=GovernanceConfig)
    provenance: ProvenanceConfig = Field(default_factory=ProvenanceConfig)
    isolation_forest: IsolationForestSettings = Field(default_factory=IsolationForestSettings)
    statistical_detector: StatisticalDetectorSettings = Field(
        default_factory=StatisticalDetectorSettings
    )
    business_metrics_detector: BusinessMetricsDetectorSettings = Field(
        default_factory=BusinessMetricsDetectorSettings
    )
    severity_thresholds: SeverityThresholdsConfig = Field(
        default_factory=SeverityThresholdsConfig
    )
    features: FeatureDefinitionsConfig = Field(default_factory=FeatureDefinitionsConfig)

    def features_for_pipeline(self, pipeline_name: str) -> list[str]:
        """Return configured operational ML features for a given pipeline."""
        return list(
            self.features.per_pipeline.get(pipeline_name, self.features.default_operational)
        )

    def detector_status(
        self,
        pipeline_name: str,
        detector_name: str,
    ) -> DetectorOperationalStatus:
        """Resolve effective operational status (ACTIVE, ADVISORY_ONLY, or DISABLED)."""
        if detector_name == "isolation_forest" and not self.detectors.isolation_forest_enabled:
            return DetectorOperationalStatus.DISABLED
        if detector_name == "statistical_robust_z" and not self.detectors.statistical_enabled:
            return DetectorOperationalStatus.DISABLED
        if (
            detector_name == "business_metrics_robust_z"
            and not self.detectors.business_metrics_enabled
        ):
            return DetectorOperationalStatus.DISABLED

        pipe_policies = self.governance.policies.get(pipeline_name, {})
        return pipe_policies.get(detector_name, self.governance.default_status)


class LineageStorageLayer(StrEnum):
    """Supported storage layers for registered datasets."""

    RAW = "RAW"
    STAGING = "STAGING"
    BRONZE = "BRONZE"
    SILVER = "SILVER"
    QUARANTINE = "QUARANTINE"
    GOLD = "GOLD"
    EXTERNAL = "EXTERNAL"


class LineageTransformationType(StrEnum):
    """Supported column transformation classifications."""

    DIRECT_COPY = "DIRECT_COPY"
    RENAME = "RENAME"
    CAST = "CAST"
    FILTER = "FILTER"
    AGGREGATION = "AGGREGATION"
    DERIVED = "DERIVED"
    JOIN = "JOIN"
    UNKNOWN = "UNKNOWN"


class LineageDatasetDef(BaseModel):
    """Declared dataset entry in ``config/lineage.yaml``."""

    dataset_name: str
    path: str
    storage_layer: LineageStorageLayer
    file_format: str = "parquet"
    business_output: bool = False
    description: str = ""


class LineagePipelineDef(BaseModel):
    """Declared pipeline inputs, outputs, and upstream dependencies."""

    inputs: list[str] = Field(default_factory=list)
    outputs: list[str] = Field(default_factory=list)
    quarantine_outputs: list[str] = Field(default_factory=list)
    depends_on_pipelines: list[str] = Field(default_factory=list)


class LineageColumnMappingDef(BaseModel):
    """Declared column-level transformation mapping with code evidence."""

    source_dataset: str
    source_column: str
    target_dataset: str
    target_column: str
    transformation_type: LineageTransformationType = LineageTransformationType.UNKNOWN
    transformation_expression: str = ""
    pipeline_name: str
    evidence_source: str = "config/lineage.yaml"


class LineageFileConfig(BaseModel):
    """Top-level validated static lineage configuration from ``config/lineage.yaml``."""

    version: str = "1.0"
    namespace: str = "traceguard"
    datasets: dict[str, LineageDatasetDef] = Field(default_factory=dict)
    pipelines: dict[str, LineagePipelineDef] = Field(default_factory=dict)
    column_mappings: list[LineageColumnMappingDef] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_internal_references(self) -> LineageFileConfig:
        dataset_ids = set(self.datasets.keys())
        pipeline_ids = set(self.pipelines.keys())

        for pname, pdef in self.pipelines.items():
            for ref in pdef.inputs + pdef.outputs + pdef.quarantine_outputs:
                if ref not in dataset_ids:
                    raise ValueError(
                        f"Lineage pipeline '{pname}' references unknown dataset '{ref}'."
                    )
            for dep in pdef.depends_on_pipelines:
                if dep not in pipeline_ids:
                    raise ValueError(
                        f"Lineage pipeline '{pname}' references unknown upstream pipeline '{dep}'."
                    )
                if dep == pname:
                    raise ValueError(f"Lineage pipeline '{pname}' cannot depend on itself.")

        for m in self.column_mappings:
            if m.source_dataset not in dataset_ids:
                raise ValueError(
                    f"Column mapping references unknown source dataset '{m.source_dataset}'."
                )
            if m.target_dataset not in dataset_ids:
                raise ValueError(
                    f"Column mapping references unknown target dataset '{m.target_dataset}'."
                )
            if m.pipeline_name not in pipeline_ids:
                raise ValueError(
                    f"Column mapping references unknown pipeline '{m.pipeline_name}'."
                )
        return self


class OllamaSettings(BaseModel):
    """Local Ollama runtime settings strictly restricted to localhost."""

    base_url: str = "http://127.0.0.1:11434"
    llm_model: str = "qwen3:4b"
    embedding_model: str = "nomic-embed-text"
    candidate_llm_models: list[str] = Field(default_factory=lambda: ["qwen3:4b"])
    request_timeout_seconds: int = Field(default=600, ge=5, le=900)
    max_context_tokens: int = Field(default=8192, ge=1024, le=32768)
    max_output_tokens: int = Field(default=900, ge=128, le=8192)
    temperature: float = Field(default=0.1, ge=0.0, le=1.0)
    max_concurrency: int = Field(default=1, ge=1, le=2)
    max_embedding_input_chars: int = Field(default=3200, ge=200, le=16000)
    disable_thinking: bool = True

    @model_validator(mode="after")
    def validate_localhost_only(self) -> OllamaSettings:
        from urllib.parse import urlparse

        parsed = urlparse(self.base_url.strip())
        if parsed.scheme not in {"http", "https"} or parsed.hostname not in {
            "127.0.0.1",
            "localhost",
            "::1",
        }:
            raise ValueError(
                "Ollama base_url must stay on localhost (127.0.0.1 or localhost)."
            )
        return self


class AIChunkingSettings(BaseModel):
    """Document chunking parameters including evidence-type-specific budgets."""

    target_tokens: int = Field(default=500, ge=100, le=2000)
    overlap_tokens: int = Field(default=70, ge=0, le=500)
    chars_per_token_estimate: int = Field(default=4, ge=2, le=8)
    deduplicate_chunks: bool = True
    per_type_target_tokens: dict[str, int] = Field(
        default_factory=lambda: {
            "INCIDENT": 450,
            "PIPELINE_RUN": 420,
            "QUALITY_RESULT": 380,
            "LINEAGE": 440,
            "DATASET_VERSION": 350,
            "ML_ANOMALY": 340,
            "LOG_EVENT": 420,
            "HISTORICAL_RESOLUTION": 320,
            "PIPELINE_CONFIGURATION": 340,
            "APPLICATION_DOCUMENTATION": 300,
        }
    )


class AIRetrievalSettings(BaseModel):
    """Hybrid FTS5 + NumPy vector similarity retrieval, ranking, and context budget settings."""

    top_k_lexical: int = Field(default=12, ge=1, le=50)
    top_k_semantic: int = Field(default=12, ge=1, le=50)
    final_context_documents: int = Field(default=6, ge=1, le=20)
    min_similarity_threshold: float = Field(default=0.08, ge=-1.0, le=1.0)
    rrf_k: int = Field(default=60, ge=1, le=200)
    enable_evidence_budget: bool = True
    context_char_budget: int = Field(default=4500, ge=1200, le=32000)
    max_single_block_chars: int = Field(default=520, ge=200, le=4000)
    exact_incident_boost: float = Field(default=0.025, ge=0.0, le=1.0)
    exact_run_boost: float = Field(default=0.020, ge=0.0, le=1.0)
    dataset_match_boost: float = Field(default=0.012, ge=0.0, le=1.0)
    pipeline_match_boost: float = Field(default=0.008, ge=0.0, le=1.0)
    doc_penalty_multiplier: float = Field(default=0.35, ge=0.0, le=1.0)
    max_docs_per_evidence_type: dict[str, int] = Field(
        default_factory=lambda: {
            "INCIDENT": 1,
            "PIPELINE_RUN": 1,
            "QUALITY_RESULT": 2,
            "ML_ANOMALY": 1,
            "LINEAGE": 1,
            "DATASET_VERSION": 1,
            "HISTORICAL_RESOLUTION": 1,
            "LOG_EVENT": 1,
            "PIPELINE_CONFIGURATION": 1,
            "APPLICATION_DOCUMENTATION": 1,
        }
    )
    evidence_type_weights: dict[str, float] = Field(
        default_factory=lambda: {
            "INCIDENT": 0.050,
            "PIPELINE_RUN": 0.042,
            "QUALITY_RESULT": 0.036,
            "ML_ANOMALY": 0.028,
            "LINEAGE": 0.024,
            "DATASET_VERSION": 0.018,
            "LOG_EVENT": 0.014,
            "HISTORICAL_RESOLUTION": 0.010,
            "PIPELINE_CONFIGURATION": 0.006,
            "APPLICATION_DOCUMENTATION": 0.002,
        }
    )


class AIRedactionSettings(BaseModel):
    """Configurable sensitive pattern redaction settings before indexing."""

    enabled: bool = True
    redact_emails: bool = True
    redact_phones: bool = True
    redact_api_keys: bool = True
    custom_patterns: list[str] = Field(default_factory=list)


class AISafetySettings(BaseModel):
    """Read-only AI execution and prompt safety boundaries."""

    read_only_mode: bool = True
    max_log_lines_scanned: int = Field(default=1500, ge=50, le=50000)
    max_repair_attempts: int = Field(default=1, ge=0, le=2)
    store_raw_response: bool = True


class AIFileConfig(BaseModel):
    """Top-level configuration parsed from ``config/ai.yaml``."""

    ollama: OllamaSettings = Field(default_factory=OllamaSettings)
    chunking: AIChunkingSettings = Field(default_factory=AIChunkingSettings)
    retrieval: AIRetrievalSettings = Field(default_factory=AIRetrievalSettings)
    redaction: AIRedactionSettings = Field(default_factory=AIRedactionSettings)
    safety: AISafetySettings = Field(default_factory=AISafetySettings)


class TopicDefinitionConfig(BaseModel):
    """Configuration for a single Kafka topic and its partition key."""

    name: str
    partitions: int = Field(default=2, ge=1, le=8)
    replication_factor: int = Field(default=1, ge=1, le=3)
    partition_key_field: str = "pipeline_name"


class KafkaBrokerSettings(BaseModel):
    """Localhost-only single-node KRaft Kafka connection and retry settings."""

    enabled: bool = True
    bootstrap_servers: str = "127.0.0.1:9092"
    compose_file: str = "docker-compose.kafka.yml"
    compose_profile: str = "streaming"
    client_id: str = "traceguard-local-producer"
    consumer_group: str = "traceguard-observability"
    acks: str = "all"
    enable_idempotence: bool = True
    request_timeout_ms: int = Field(default=3000, ge=250, le=30000)
    message_timeout_ms: int = Field(default=5000, ge=500, le=60000)
    broker_probe_timeout_ms: int = Field(default=350, ge=100, le=5000)
    max_retries: int = Field(default=3, ge=0, le=10)
    retry_backoff_ms: int = Field(default=150, ge=20, le=5000)
    auto_dispatch_when_broker_online: bool = False
    bounded_queue_max_messages: int = Field(default=2000, ge=100, le=50000)

    @model_validator(mode="after")
    def validate_localhost_broker(self) -> KafkaBrokerSettings:
        for entry in self.bootstrap_servers.split(","):
            host = entry.strip().split(":", 1)[0].lower()
            if host not in {"127.0.0.1", "localhost", "::1"}:
                raise ValueError(
                    "Kafka bootstrap_servers must bind locally (localhost/127.0.0.1), "
                    f"got '{host}'."
                )
        return self


class StreamingTopicsConfig(BaseModel):
    """Configured Kafka topics mapped to operational domains."""

    pipeline_events: TopicDefinitionConfig = Field(
        default_factory=lambda: TopicDefinitionConfig(
            name="traceguard.pipeline-events", partitions=2, partition_key_field="pipeline_name"
        )
    )
    quality_events: TopicDefinitionConfig = Field(
        default_factory=lambda: TopicDefinitionConfig(
            name="traceguard.quality-events", partitions=2, partition_key_field="pipeline_name"
        )
    )
    anomaly_events: TopicDefinitionConfig = Field(
        default_factory=lambda: TopicDefinitionConfig(
            name="traceguard.anomaly-events", partitions=2, partition_key_field="pipeline_name"
        )
    )
    incident_events: TopicDefinitionConfig = Field(
        default_factory=lambda: TopicDefinitionConfig(
            name="traceguard.incident-events", partitions=2, partition_key_field="incident_id"
        )
    )
    lineage_events: TopicDefinitionConfig = Field(
        default_factory=lambda: TopicDefinitionConfig(
            name="traceguard.lineage-events", partitions=2, partition_key_field="dataset_id"
        )
    )
    recovery_events: TopicDefinitionConfig = Field(
        default_factory=lambda: TopicDefinitionConfig(
            name="traceguard.recovery-events", partitions=2, partition_key_field="incident_id"
        )
    )
    dlq: TopicDefinitionConfig = Field(
        default_factory=lambda: TopicDefinitionConfig(
            name="traceguard.dlq", partitions=1, partition_key_field="event_id"
        )
    )


class OutboxSettings(BaseModel):
    dispatch_batch_size: int = Field(default=100, ge=1, le=2000)
    max_dispatch_attempts: int = Field(default=5, ge=1, le=50)


class ConsumerSettings(BaseModel):
    poll_timeout_seconds: float = Field(default=0.5, ge=0.05, le=10.0)
    max_messages_per_run: int = Field(default=500, ge=1, le=10000)
    max_processing_retries: int = Field(default=2, ge=0, le=10)
    session_timeout_ms: int = Field(default=10000, ge=2000, le=60000)


class ProcessorSettings(BaseModel):
    window_minutes: list[int] = Field(default_factory=lambda: [1, 5, 10])
    max_late_arrival_minutes: int = Field(default=60, ge=1, le=1440)


class ArchiveSettings(BaseModel):
    enabled: bool = True
    base_dir: str = "data/streaming/archive"
    batch_size: int = Field(default=100, ge=1, le=5000)


class StreamingFileConfig(BaseModel):
    """Top-level configuration parsed from ``config/streaming.yaml``."""

    kafka: KafkaBrokerSettings = Field(default_factory=KafkaBrokerSettings)
    topics: StreamingTopicsConfig = Field(default_factory=StreamingTopicsConfig)
    outbox: OutboxSettings = Field(default_factory=OutboxSettings)
    consumer: ConsumerSettings = Field(default_factory=ConsumerSettings)
    processor: ProcessorSettings = Field(default_factory=ProcessorSettings)
    archive: ArchiveSettings = Field(default_factory=ArchiveSettings)


class SparkRuntimeSettings(BaseModel):
    spark_version: str = "4.1.4"
    pyspark_version: str = "4.1.4"
    scala_binary_version: str = "2.13"
    java_min_version: int = Field(default=17, ge=17, le=25)
    app_name: str = "TraceGuard-Lakehouse"
    master: str = "local[2]"
    driver_memory: str = "2g"
    sql_shuffle_partitions: int = Field(default=4, ge=1, le=64)
    default_parallelism: int = Field(default=2, ge=1, le=32)
    adaptive_enabled: bool = True
    auto_broadcast_join_threshold_mb: int = Field(default=10, ge=0, le=128)
    timezone: str = "UTC"
    log_level: str = "WARN"
    ui_enabled: bool = False


class IcebergCatalogSettings(BaseModel):
    iceberg_version: str = "1.12.0"
    runtime_coordinate: str = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"
    catalog_name: str = "traceguard"
    catalog_type: str = "hadoop"
    warehouse_dir: str = "data/lakehouse/warehouse"
    namespaces: list[str] = Field(
        default_factory=lambda: ["bronze", "silver", "gold", "streaming"]
    )
    reserved_tables: list[str] = Field(
        default_factory=lambda: ["traceguard.streaming.pipeline_events"]
    )


class ScaleDataSettings(BaseModel):
    output_dir: str = "data/spark_benchmarks"
    supported_order_counts: list[int] = Field(
        default_factory=lambda: [100000, 250000, 500000, 1000000]
    )
    default_orders: int = Field(default=250000, ge=1000, le=2000000)
    default_customers_ratio: float = Field(default=0.10, gt=0.0, le=1.0)
    min_customers: int = Field(default=5000, ge=10)
    max_customers: int = Field(default=100000, ge=100)
    chunk_size: int = Field(default=50000, ge=1000, le=250000)
    days: int = Field(default=60, ge=1, le=365)
    default_seed: int = 42


class SparkBenchmarkSettings(BaseModel):
    default_orders: int = Field(default=250000, ge=1000, le=2000000)
    warmup_runs: int = Field(default=1, ge=0, le=5)
    measured_trials: int = Field(default=3, ge=1, le=10)
    report_dir: str = "data/lakehouse/benchmarks"
    revenue_tolerance: float = Field(default=0.01, gt=0.0)
    aov_tolerance: float = Field(default=0.01, gt=0.0)


class SparkStreamingSettings(BaseModel):
    connector_coordinate: str = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4"
    kafka_clients_version: str = "3.9.1"
    bootstrap_servers: str = "127.0.0.1:9092"
    consumer_group_id: str = "traceguard-spark-iceberg"
    topics: list[str] = Field(
        default_factory=lambda: [
            "traceguard.pipeline-events",
            "traceguard.quality-events",
            "traceguard.anomaly-events",
            "traceguard.incident-events",
            "traceguard.lineage-events",
            "traceguard.recovery-events",
        ]
    )
    starting_offsets: str = "latest"
    backfill_starting_offsets: str = "earliest"
    max_offsets_per_trigger: int = Field(default=200, ge=1, le=10000)
    trigger_interval_seconds: int = Field(default=10, ge=1, le=300)
    fail_on_data_loss: bool = True
    watermark_delay_minutes: int = Field(default=10, ge=1, le=1440)
    checkpoint_base_dir: str = "data/lakehouse/checkpoints/kafka_to_iceberg"
    query_name_events: str = "traceguard_kafka_to_iceberg_events"
    query_name_metrics: str = "traceguard_kafka_to_iceberg_metrics_1m"
    operational_events_table: str = "streaming.operational_events"
    rejected_events_table: str = "streaming.rejected_events"
    pipeline_metrics_1m_table: str = "streaming.pipeline_metrics_1m"


class SparkFileConfig(BaseModel):
    """Top-level configuration parsed from ``config/spark.yaml``."""

    spark: SparkRuntimeSettings = Field(default_factory=SparkRuntimeSettings)
    iceberg: IcebergCatalogSettings = Field(default_factory=IcebergCatalogSettings)
    scale_data: ScaleDataSettings = Field(default_factory=ScaleDataSettings)
    benchmark: SparkBenchmarkSettings = Field(default_factory=SparkBenchmarkSettings)
    streaming: SparkStreamingSettings = Field(default_factory=SparkStreamingSettings)
