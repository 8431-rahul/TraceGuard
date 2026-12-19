"""SQLite metadata database connection and schema initialization."""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS pipeline_definitions (
    pipeline_name TEXT PRIMARY KEY,
    dataset_name TEXT NOT NULL,
    description TEXT NOT NULL,
    depends_on_json TEXT NOT NULL,
    config_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id TEXT PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    execution_status TEXT NOT NULL CHECK (
        execution_status IN ('RUNNING', 'SUCCESS', 'WARNING', 'FAILED')
    ),
    start_timestamp TEXT NOT NULL,
    end_timestamp TEXT,
    execution_duration REAL,
    records_read INTEGER NOT NULL DEFAULT 0,
    records_written INTEGER NOT NULL DEFAULT 0,
    number_of_invalid_records INTEGER NOT NULL DEFAULT 0,
    duplicate_percentage REAL NOT NULL DEFAULT 0.0,
    null_percentage REAL NOT NULL DEFAULT 0.0,
    schema_fingerprint TEXT,
    injected_fault TEXT,
    error_message TEXT,
    execution_metadata TEXT,
    FOREIGN KEY (pipeline_name) REFERENCES pipeline_definitions (pipeline_name)
);

CREATE TABLE IF NOT EXISTS quality_results (
    check_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    check_name TEXT NOT NULL,
    dataset_name TEXT NOT NULL,
    check_status TEXT NOT NULL CHECK (
        check_status IN ('PASS', 'WARNING', 'FAIL')
    ),
    observed_value TEXT NOT NULL,
    expected_value TEXT NOT NULL,
    failure_message TEXT,
    executed_at TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES pipeline_runs (run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS incidents (
    incident_id TEXT PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    run_id TEXT NOT NULL,
    incident_type TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (
        severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')
    ),
    description TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    incident_status TEXT NOT NULL CHECK (
        incident_status IN ('OPEN', 'ACKNOWLEDGED', 'RESOLVED')
    ),
    evidence_json TEXT,
    FOREIGN KEY (pipeline_name) REFERENCES pipeline_definitions (pipeline_name),
    FOREIGN KEY (run_id) REFERENCES pipeline_runs (run_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_pipeline_start
    ON pipeline_runs (pipeline_name, start_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_status
    ON pipeline_runs (execution_status);

CREATE INDEX IF NOT EXISTS idx_quality_results_run_id
    ON quality_results (run_id);

CREATE INDEX IF NOT EXISTS idx_quality_results_dataset
    ON quality_results (dataset_name, executed_at DESC);

CREATE INDEX IF NOT EXISTS idx_incidents_status_observed
    ON incidents (incident_status, observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_incidents_pipeline
    ON incidents (pipeline_name, observed_at DESC);

CREATE TABLE IF NOT EXISTS telemetry_observations (
    observation_id TEXT PRIMARY KEY,
    observation_kind TEXT NOT NULL CHECK (
        observation_kind IN ('PIPELINE', 'BUSINESS')
    ),
    pipeline_name TEXT,
    observation_timestamp TEXT NOT NULL,
    observation_date TEXT NOT NULL,
    source_type TEXT NOT NULL CHECK (
        source_type IN ('SIMULATED', 'LIVE')
    ),
    scenario_name TEXT NOT NULL DEFAULT 'normal',
    anomaly_label INTEGER,
    source_run_id TEXT,
    execution_duration_seconds REAL,
    records_read INTEGER,
    records_written INTEGER,
    invalid_records INTEGER,
    null_percentage REAL,
    duplicate_percentage REAL,
    records_per_second REAL,
    throughput REAL,
    output_input_ratio REAL,
    quality_failure_count INTEGER,
    schema_change_indicator INTEGER,
    total_orders INTEGER,
    total_revenue REAL,
    average_order_value REAL,
    failed_orders INTEGER,
    revenue_change_percentage REAL,
    order_volume_change_percentage REAL,
    is_complete_day INTEGER NOT NULL DEFAULT 1,
    completeness_reason TEXT,
    source_coverage_hours REAL,
    timezone_name TEXT NOT NULL DEFAULT 'UTC',
    execution_provenance TEXT NOT NULL DEFAULT 'SIMULATED_TELEMETRY',
    business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    metadata_json TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS anomaly_models (
    model_id TEXT PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    model_version TEXT NOT NULL,
    algorithm TEXT NOT NULL,
    training_timestamp TEXT NOT NULL,
    training_source_type TEXT NOT NULL CHECK (
        training_source_type IN ('SIMULATED', 'LIVE')
    ),
    execution_provenance TEXT NOT NULL DEFAULT 'SIMULATED_TELEMETRY',
    business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    training_observation_count INTEGER NOT NULL DEFAULT 0,
    calibration_observation_count INTEGER NOT NULL DEFAULT 0,
    training_window_start TEXT,
    training_window_end TEXT,
    calibration_window_start TEXT,
    calibration_window_end TEXT,
    holdout_window_start TEXT,
    holdout_window_end TEXT,
    calibration_threshold REAL,
    target_false_positive_rate REAL,
    observed_calibration_fpr REAL,
    calibration_status TEXT NOT NULL DEFAULT 'CALIBRATED',
    features_json TEXT NOT NULL,
    hyperparameters_json TEXT NOT NULL,
    artifact_path TEXT,
    status TEXT NOT NULL CHECK (
        status IN ('TRAINED', 'INSUFFICIENT_DATA', 'FAILED')
    ),
    status_message TEXT,
    is_active INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS anomaly_scores (
    anomaly_id TEXT PRIMARY KEY,
    observation_id TEXT NOT NULL,
    pipeline_name TEXT,
    detector_name TEXT NOT NULL,
    model_version TEXT NOT NULL,
    anomaly_score REAL NOT NULL,
    configured_threshold REAL NOT NULL,
    severity TEXT NOT NULL CHECK (
        severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')
    ),
    anomaly_type TEXT NOT NULL,
    is_anomaly INTEGER NOT NULL,
    detector_status TEXT NOT NULL DEFAULT 'SCORED',
    detector_operational_status TEXT NOT NULL DEFAULT 'ACTIVE',
    observed_value REAL,
    expected_value REAL,
    percentage_deviation REAL,
    detection_timestamp TEXT NOT NULL,
    contributing_signals_json TEXT NOT NULL,
    observed_metrics_json TEXT NOT NULL,
    baseline_metrics_json TEXT NOT NULL,
    explanation TEXT NOT NULL,
    recommended_investigation TEXT NOT NULL,
    detection_source TEXT NOT NULL,
    source_type TEXT NOT NULL CHECK (
        source_type IN ('SIMULATED', 'LIVE')
    ),
    execution_provenance TEXT NOT NULL DEFAULT 'SIMULATED_TELEMETRY',
    business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    incident_id TEXT,
    FOREIGN KEY (observation_id)
        REFERENCES telemetry_observations (observation_id) ON DELETE CASCADE,
    FOREIGN KEY (incident_id)
        REFERENCES incidents (incident_id) ON DELETE SET NULL
);

CREATE TABLE IF NOT EXISTS anomaly_evaluations (
    evaluation_id TEXT PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    detector_name TEXT NOT NULL,
    model_version TEXT NOT NULL,
    dataset_type TEXT NOT NULL,
    train_period TEXT,
    test_period TEXT,
    training_observation_count INTEGER NOT NULL DEFAULT 0,
    calibration_observation_count INTEGER NOT NULL DEFAULT 0,
    total_test_observations INTEGER NOT NULL,
    positive_count INTEGER NOT NULL,
    normal_count INTEGER NOT NULL DEFAULT 0,
    true_positives INTEGER NOT NULL,
    true_negatives INTEGER NOT NULL,
    false_positives INTEGER NOT NULL,
    false_negatives INTEGER NOT NULL,
    precision_score REAL,
    recall_score REAL,
    f1_score REAL,
    false_positive_rate REAL,
    target_false_positive_rate REAL,
    observed_calibration_fpr REAL,
    calibration_status TEXT NOT NULL DEFAULT 'CALIBRATED',
    detector_operational_status TEXT NOT NULL DEFAULT 'ACTIVE',
    execution_provenance TEXT NOT NULL DEFAULT 'SIMULATED_TELEMETRY',
    business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    roc_auc REAL,
    pr_auc REAL,
    confusion_matrix_json TEXT NOT NULL,
    notes TEXT,
    evaluated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS anomaly_configurations (
    config_id TEXT PRIMARY KEY,
    config_name TEXT NOT NULL UNIQUE,
    config_version TEXT NOT NULL,
    config_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lineage_datasets (
    dataset_id TEXT PRIMARY KEY,
    dataset_name TEXT NOT NULL,
    canonical_path TEXT NOT NULL UNIQUE,
    storage_layer TEXT NOT NULL CHECK (
        storage_layer IN ('RAW', 'STAGING', 'BRONZE', 'SILVER', 'QUARANTINE', 'GOLD', 'EXTERNAL')
    ),
    file_format TEXT NOT NULL CHECK (
        file_format IN ('csv', 'parquet', 'json', 'unknown')
    ),
    schema_fingerprint TEXT,
    detected_columns_json TEXT NOT NULL DEFAULT '[]',
    column_types_json TEXT NOT NULL DEFAULT '{}',
    row_count INTEGER,
    business_output INTEGER NOT NULL DEFAULT 0,
    business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    is_declared INTEGER NOT NULL DEFAULT 0,
    registration_timestamp TEXT NOT NULL,
    last_updated_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lineage_pipeline_runs (
    lineage_run_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL UNIQUE,
    pipeline_name TEXT NOT NULL,
    execution_status TEXT NOT NULL CHECK (
        execution_status IN ('RUNNING', 'SUCCESS', 'WARNING', 'FAILED')
    ),
    execution_start TEXT NOT NULL,
    execution_end TEXT,
    execution_provenance TEXT NOT NULL DEFAULT 'OBSERVED_LOCAL_EXECUTION',
    business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    injected_fault TEXT,
    error_message TEXT,
    metadata_json TEXT,
    FOREIGN KEY (run_id) REFERENCES pipeline_runs (run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS lineage_dataset_versions (
    dataset_version_id TEXT PRIMARY KEY,
    dataset_id TEXT NOT NULL,
    producing_pipeline TEXT NOT NULL,
    producing_run_id TEXT NOT NULL,
    lineage_run_id TEXT,
    created_timestamp TEXT NOT NULL,
    record_count INTEGER NOT NULL DEFAULT 0,
    schema_fingerprint TEXT,
    content_fingerprint TEXT,
    version_status TEXT NOT NULL CHECK (
        version_status IN ('VALID', 'INVALID', 'PARTIAL', 'QUARANTINED')
    ),
    execution_provenance TEXT NOT NULL DEFAULT 'OBSERVED_LOCAL_EXECUTION',
    business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    file_path TEXT NOT NULL,
    notes TEXT,
    FOREIGN KEY (dataset_id) REFERENCES lineage_datasets (dataset_id),
    FOREIGN KEY (producing_run_id) REFERENCES pipeline_runs (run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS lineage_inputs (
    input_id INTEGER PRIMARY KEY AUTOINCREMENT,
    lineage_run_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    pipeline_name TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    dataset_version_id TEXT,
    input_path TEXT NOT NULL,
    record_count INTEGER,
    schema_fingerprint TEXT,
    is_staged_override INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (lineage_run_id)
        REFERENCES lineage_pipeline_runs (lineage_run_id) ON DELETE CASCADE,
    FOREIGN KEY (dataset_id) REFERENCES lineage_datasets (dataset_id),
    UNIQUE (lineage_run_id, dataset_id)
);

CREATE TABLE IF NOT EXISTS lineage_outputs (
    output_id INTEGER PRIMARY KEY AUTOINCREMENT,
    lineage_run_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    pipeline_name TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    dataset_version_id TEXT NOT NULL,
    output_path TEXT NOT NULL,
    record_count INTEGER NOT NULL DEFAULT 0,
    schema_fingerprint TEXT,
    version_status TEXT NOT NULL CHECK (
        version_status IN ('VALID', 'INVALID', 'PARTIAL', 'QUARANTINED')
    ),
    FOREIGN KEY (lineage_run_id)
        REFERENCES lineage_pipeline_runs (lineage_run_id) ON DELETE CASCADE,
    FOREIGN KEY (dataset_id) REFERENCES lineage_datasets (dataset_id),
    FOREIGN KEY (dataset_version_id) REFERENCES lineage_dataset_versions (dataset_version_id),
    UNIQUE (lineage_run_id, dataset_id)
);

CREATE TABLE IF NOT EXISTS lineage_edges (
    edge_id TEXT PRIMARY KEY,
    source_node_id TEXT NOT NULL,
    source_node_type TEXT NOT NULL CHECK (source_node_type IN ('DATASET', 'PIPELINE')),
    target_node_id TEXT NOT NULL,
    target_node_type TEXT NOT NULL CHECK (target_node_type IN ('DATASET', 'PIPELINE')),
    pipeline_name TEXT NOT NULL,
    relationship_type TEXT NOT NULL CHECK (
        relationship_type IN ('CONSUMES', 'PRODUCES', 'QUARANTINES')
    ),
    origin TEXT NOT NULL CHECK (origin IN ('DECLARED', 'OBSERVED', 'DECLARED_AND_OBSERVED')),
    first_seen_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    UNIQUE (source_node_id, target_node_id, relationship_type)
);

CREATE TABLE IF NOT EXISTS lineage_column_mappings (
    mapping_id TEXT PRIMARY KEY,
    source_dataset TEXT NOT NULL,
    source_column TEXT NOT NULL,
    target_dataset TEXT NOT NULL,
    target_column TEXT NOT NULL,
    transformation_type TEXT NOT NULL CHECK (
        transformation_type IN (
            'DIRECT_COPY', 'RENAME', 'CAST', 'FILTER',
            'AGGREGATION', 'DERIVED', 'JOIN', 'UNKNOWN'
        )
    ),
    transformation_expression TEXT NOT NULL DEFAULT '',
    pipeline_name TEXT NOT NULL,
    evidence_source TEXT NOT NULL,
    origin TEXT NOT NULL CHECK (origin IN ('DECLARED', 'OBSERVED', 'DECLARED_AND_OBSERVED')),
    updated_at TEXT NOT NULL,
    UNIQUE (
        source_dataset, source_column, target_dataset,
        target_column, pipeline_name, transformation_type
    )
);

CREATE TABLE IF NOT EXISTS lineage_impact_snapshots (
    snapshot_id TEXT PRIMARY KEY,
    root_asset_id TEXT NOT NULL,
    root_asset_type TEXT NOT NULL CHECK (
        root_asset_type IN ('DATASET', 'PIPELINE', 'RUN', 'INCIDENT', 'COLUMN')
    ),
    root_run_id TEXT,
    incident_id TEXT,
    direct_downstream_datasets_count INTEGER NOT NULL DEFAULT 0,
    transitive_downstream_datasets_count INTEGER NOT NULL DEFAULT 0,
    affected_pipelines_count INTEGER NOT NULL DEFAULT 0,
    affected_business_outputs_count INTEGER NOT NULL DEFAULT 0,
    max_impact_depth INTEGER NOT NULL DEFAULT 0,
    impact_summary_json TEXT NOT NULL,
    execution_provenance TEXT NOT NULL DEFAULT 'OBSERVED_LOCAL_EXECUTION',
    business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lineage_incident_impacts (
    impact_record_id TEXT PRIMARY KEY,
    snapshot_id TEXT NOT NULL,
    incident_id TEXT NOT NULL,
    root_pipeline_name TEXT NOT NULL,
    root_run_id TEXT NOT NULL,
    impacted_asset_id TEXT NOT NULL,
    impacted_asset_type TEXT NOT NULL CHECK (
        impacted_asset_type IN ('DATASET', 'PIPELINE', 'BUSINESS_OUTPUT')
    ),
    operational_status TEXT NOT NULL DEFAULT 'NONE',
    dataset_validity TEXT,
    is_stale INTEGER NOT NULL DEFAULT 0,
    preserved_valid_version_id TEXT,
    impact_classification TEXT NOT NULL CHECK (
        impact_classification IN (
            'POTENTIALLY_IMPACTED', 'CONFIRMED_IMPACTED',
            'VALIDATED_RECOVERED', 'UNKNOWN_IMPACT'
        )
    ),
    dependency_origin TEXT NOT NULL,
    impact_depth INTEGER NOT NULL DEFAULT 0,
    dependency_path TEXT NOT NULL,
    dataset_version_id TEXT,
    explanation TEXT NOT NULL,
    execution_provenance TEXT NOT NULL DEFAULT 'OBSERVED_LOCAL_EXECUTION',
    business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    created_at TEXT NOT NULL,
    FOREIGN KEY (snapshot_id) REFERENCES lineage_impact_snapshots (snapshot_id) ON DELETE CASCADE,
    FOREIGN KEY (incident_id) REFERENCES incidents (incident_id) ON DELETE CASCADE,
    UNIQUE (incident_id, impacted_asset_id, impacted_asset_type)
);

CREATE TABLE IF NOT EXISTS ai_investigations (
    investigation_id TEXT PRIMARY KEY,
    incident_id TEXT NOT NULL,
    user_question TEXT NOT NULL,
    model_name TEXT NOT NULL,
    embedding_model_name TEXT NOT NULL,
    investigation_status TEXT NOT NULL CHECK (
        investigation_status IN (
            'COMPLETED', 'FAILED', 'UNAVAILABLE', 'VALIDATION_FAILED'
        )
    ),
    created_timestamp TEXT NOT NULL,
    execution_duration REAL NOT NULL DEFAULT 0.0,
    source_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    error_message TEXT,
    FOREIGN KEY (incident_id) REFERENCES incidents (incident_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS ai_investigation_evidence (
    entry_id INTEGER PRIMARY KEY AUTOINCREMENT,
    investigation_id TEXT NOT NULL,
    evidence_id TEXT NOT NULL,
    evidence_type TEXT NOT NULL,
    source_reference TEXT NOT NULL,
    retrieval_rank INTEGER NOT NULL,
    lexical_score REAL,
    semantic_score REAL,
    rrf_score REAL,
    inclusion_reason TEXT NOT NULL,
    content_snippet TEXT NOT NULL,
    FOREIGN KEY (investigation_id) REFERENCES ai_investigations (investigation_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS ai_investigation_responses (
    response_id TEXT PRIMARY KEY,
    investigation_id TEXT NOT NULL,
    structured_response_json TEXT,
    raw_response_reference TEXT,
    validation_status TEXT NOT NULL CHECK (
        validation_status IN ('PASSED', 'PASSED_WITH_WARNINGS', 'FAILED')
    ),
    verification_warnings_json TEXT NOT NULL DEFAULT '[]',
    created_timestamp TEXT NOT NULL,
    FOREIGN KEY (investigation_id) REFERENCES ai_investigations (investigation_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rag_documents (
    document_id TEXT PRIMARY KEY,
    document_type TEXT NOT NULL,
    source_reference TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    pipeline_name TEXT,
    incident_id TEXT,
    indexing_status TEXT NOT NULL CHECK (
        indexing_status IN ('INDEXED', 'SUPERSEDED', 'FAILED')
    ),
    created_timestamp TEXT NOT NULL,
    updated_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS rag_chunks (
    chunk_id TEXT PRIMARY KEY,
    document_id TEXT NOT NULL,
    chunk_text TEXT NOT NULL,
    chunk_sequence INTEGER NOT NULL,
    embedding_vector BLOB,
    embedding_model TEXT NOT NULL,
    embedding_dimension INTEGER NOT NULL DEFAULT 0,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    FOREIGN KEY (document_id) REFERENCES rag_documents (document_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rag_index_history (
    operation_id TEXT PRIMARY KEY,
    operation_type TEXT NOT NULL,
    documents_scanned INTEGER NOT NULL DEFAULT 0,
    documents_indexed INTEGER NOT NULL DEFAULT 0,
    documents_skipped INTEGER NOT NULL DEFAULT 0,
    documents_superseded INTEGER NOT NULL DEFAULT 0,
    chunks_written INTEGER NOT NULL DEFAULT 0,
    embedding_model TEXT NOT NULL,
    fts5_enabled INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    notes TEXT,
    created_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ai_investigation_metrics (
    investigation_id TEXT PRIMARY KEY,
    evidence_collection_ms REAL NOT NULL DEFAULT 0.0,
    document_processing_ms REAL NOT NULL DEFAULT 0.0,
    embedding_generation_ms REAL NOT NULL DEFAULT 0.0,
    keyword_retrieval_ms REAL NOT NULL DEFAULT 0.0,
    vector_retrieval_ms REAL NOT NULL DEFAULT 0.0,
    ranking_ms REAL NOT NULL DEFAULT 0.0,
    context_construction_ms REAL NOT NULL DEFAULT 0.0,
    llm_generation_ms REAL NOT NULL DEFAULT 0.0,
    response_validation_ms REAL NOT NULL DEFAULT 0.0,
    total_investigation_ms REAL NOT NULL DEFAULT 0.0,
    prompt_token_estimate INTEGER NOT NULL DEFAULT 0,
    prompt_tokens_actual INTEGER,
    generated_token_count INTEGER,
    llm_load_ms REAL,
    prompt_eval_ms REAL,
    token_eval_ms REAL,
    tokens_per_second REAL,
    retrieved_documents_count INTEGER NOT NULL DEFAULT 0,
    selected_chunks_count INTEGER NOT NULL DEFAULT 0,
    dropped_chunks_count INTEGER NOT NULL DEFAULT 0,
    embedding_cache_hits INTEGER NOT NULL DEFAULT 0,
    embedding_cache_misses INTEGER NOT NULL DEFAULT 0,
    context_utilization_pct REAL NOT NULL DEFAULT 0.0,
    bottleneck_stage TEXT NOT NULL DEFAULT 'UNKNOWN',
    selection_breakdown_json TEXT NOT NULL DEFAULT '{}',
    model_name TEXT NOT NULL,
    created_timestamp TEXT NOT NULL,
    FOREIGN KEY (investigation_id) REFERENCES ai_investigations (investigation_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rag_evaluation_runs (
    evaluation_id TEXT PRIMARY KEY,
    mode TEXT NOT NULL CHECK (mode IN ('OFFLINE_DETERMINISTIC', 'LIVE_OLLAMA')),
    model_name TEXT NOT NULL,
    embedding_model_name TEXT NOT NULL,
    scenario_count INTEGER NOT NULL DEFAULT 0,
    avg_recall_at_k REAL NOT NULL DEFAULT 0.0,
    avg_precision_at_k REAL NOT NULL DEFAULT 0.0,
    incident_filtering_accuracy REAL NOT NULL DEFAULT 0.0,
    schema_validity_rate REAL NOT NULL DEFAULT 0.0,
    avg_citation_validity_rate REAL NOT NULL DEFAULT 0.0,
    avg_evidence_coverage REAL NOT NULL DEFAULT 0.0,
    avg_unsupported_claim_rate REAL NOT NULL DEFAULT 0.0,
    avg_hypothesis_support_rate REAL NOT NULL DEFAULT 0.0,
    impact_consistency_rate REAL NOT NULL DEFAULT 0.0,
    avg_duration_seconds REAL NOT NULL DEFAULT 0.0,
    scenarios_json TEXT NOT NULL DEFAULT '[]',
    evaluated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS recovery_plans (
    plan_id TEXT PRIMARY KEY,
    incident_id TEXT NOT NULL,
    recovery_action TEXT NOT NULL,
    affected_pipeline TEXT NOT NULL,
    affected_datasets_json TEXT NOT NULL DEFAULT '[]',
    execution_order_json TEXT NOT NULL DEFAULT '[]',
    input_dataset_versions_json TEXT NOT NULL DEFAULT '{}',
    expected_output_datasets_json TEXT NOT NULL DEFAULT '[]',
    output_backup_requirements_json TEXT NOT NULL DEFAULT '[]',
    preconditions_json TEXT NOT NULL DEFAULT '{}',
    validation_steps_json TEXT NOT NULL DEFAULT '[]',
    execution_provenance TEXT NOT NULL DEFAULT 'OBSERVED_LOCAL_EXECUTION',
    business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    generated_timestamp TEXT NOT NULL,
    expiration_timestamp TEXT NOT NULL,
    plan_hash TEXT NOT NULL,
    plan_status TEXT NOT NULL,
    risk_level TEXT NOT NULL,
    unsupported_operations_json TEXT NOT NULL DEFAULT '[]',
    estimated_impact TEXT NOT NULL DEFAULT '',
    replay_window_start TEXT,
    replay_window_end TEXT,
    target_restore_version_id TEXT,
    config_hash TEXT NOT NULL DEFAULT '',
    source_fingerprints_json TEXT NOT NULL DEFAULT '{}',
    schema_fingerprints_json TEXT NOT NULL DEFAULT '{}',
    ai_advisory_summary TEXT,
    plan_json TEXT NOT NULL,
    FOREIGN KEY (incident_id) REFERENCES incidents (incident_id)
);

CREATE TABLE IF NOT EXISTS recovery_plan_steps (
    step_id TEXT PRIMARY KEY,
    plan_id TEXT NOT NULL,
    step_index INTEGER NOT NULL,
    step_name TEXT NOT NULL,
    action_type TEXT NOT NULL,
    target_pipeline TEXT,
    target_dataset TEXT,
    description TEXT NOT NULL,
    parameters_json TEXT NOT NULL DEFAULT '{}',
    FOREIGN KEY (plan_id) REFERENCES recovery_plans (plan_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS recovery_dry_runs (
    dry_run_id TEXT PRIMARY KEY,
    plan_id TEXT NOT NULL,
    plan_hash TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'DRY_RUN_ONLY',
    overall_precondition_status TEXT NOT NULL,
    preview_json TEXT NOT NULL,
    executed_at TEXT NOT NULL,
    FOREIGN KEY (plan_id) REFERENCES recovery_plans (plan_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS recovery_approvals (
    approval_id TEXT PRIMARY KEY,
    plan_id TEXT NOT NULL,
    operator_label TEXT NOT NULL,
    approval_phrase TEXT NOT NULL,
    approval_timestamp TEXT NOT NULL,
    expiration_timestamp TEXT NOT NULL,
    plan_hash TEXT NOT NULL,
    approval_status TEXT NOT NULL,
    identity_authenticated INTEGER NOT NULL DEFAULT 0,
    notes TEXT,
    FOREIGN KEY (plan_id) REFERENCES recovery_plans (plan_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS recovery_executions (
    execution_id TEXT PRIMARY KEY,
    plan_id TEXT NOT NULL,
    approval_id TEXT NOT NULL,
    incident_id TEXT NOT NULL,
    pipeline_name TEXT NOT NULL,
    action_type TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    plan_hash TEXT NOT NULL,
    execution_status TEXT NOT NULL,
    reconciliation_status TEXT NOT NULL DEFAULT 'NOT_RUN',
    started_timestamp TEXT NOT NULL,
    completed_timestamp TEXT,
    input_versions_json TEXT NOT NULL DEFAULT '{}',
    output_versions_json TEXT NOT NULL DEFAULT '{}',
    backup_locations_json TEXT NOT NULL DEFAULT '[]',
    validation_results_json TEXT NOT NULL DEFAULT '[]',
    error_message TEXT,
    execution_provenance TEXT NOT NULL DEFAULT 'OBSERVED_LOCAL_EXECUTION',
    business_data_provenance TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    FOREIGN KEY (plan_id) REFERENCES recovery_plans (plan_id),
    FOREIGN KEY (approval_id) REFERENCES recovery_approvals (approval_id),
    FOREIGN KEY (incident_id) REFERENCES incidents (incident_id)
);

CREATE TABLE IF NOT EXISTS recovery_step_results (
    step_result_id TEXT PRIMARY KEY,
    execution_id TEXT NOT NULL,
    step_index INTEGER NOT NULL,
    step_name TEXT NOT NULL,
    status TEXT NOT NULL,
    started_at TEXT NOT NULL,
    completed_at TEXT,
    details TEXT NOT NULL DEFAULT '',
    artifacts_json TEXT NOT NULL DEFAULT '{}',
    FOREIGN KEY (execution_id) REFERENCES recovery_executions (execution_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS recovery_artifacts (
    artifact_id TEXT PRIMARY KEY,
    execution_id TEXT,
    dataset_id TEXT NOT NULL,
    dataset_version_id TEXT,
    artifact_role TEXT NOT NULL,
    file_path TEXT NOT NULL,
    content_fingerprint TEXT,
    schema_fingerprint TEXT,
    record_count INTEGER,
    verified INTEGER NOT NULL DEFAULT 1,
    created_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS recovery_locks (
    lock_name TEXT PRIMARY KEY,
    execution_id TEXT NOT NULL,
    plan_id TEXT NOT NULL,
    acquired_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS recovery_audit_events (
    event_id TEXT PRIMARY KEY,
    incident_id TEXT,
    plan_id TEXT,
    approval_id TEXT,
    execution_id TEXT,
    event_type TEXT NOT NULL,
    actor_label TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT,
    details_json TEXT NOT NULL DEFAULT '{}',
    created_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS streaming_outbox (
    outbox_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    event_type TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    correlation_id TEXT NOT NULL,
    event_payload TEXT NOT NULL,
    event_status TEXT NOT NULL CHECK (
        event_status IN ('PENDING', 'PUBLISHING', 'PUBLISHED', 'FAILED')
    ),
    created_timestamp TEXT NOT NULL,
    last_attempt_timestamp TEXT,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    published_timestamp TEXT
);

CREATE TABLE IF NOT EXISTS streaming_processed_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    event_version TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition_id INTEGER,
    kafka_offset INTEGER,
    consumer_group TEXT NOT NULL,
    pipeline_name TEXT,
    incident_id TEXT,
    traceguard_run_id TEXT,
    correlation_id TEXT NOT NULL,
    execution_provenance TEXT NOT NULL,
    business_data_provenance TEXT NOT NULL,
    event_timestamp TEXT NOT NULL,
    processing_timestamp TEXT NOT NULL,
    processing_latency_ms REAL NOT NULL DEFAULT 0.0,
    is_late_event INTEGER NOT NULL DEFAULT 0,
    archived INTEGER NOT NULL DEFAULT 0,
    payload_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS streaming_dlq (
    dlq_id TEXT PRIMARY KEY,
    event_id TEXT,
    original_topic TEXT NOT NULL,
    raw_event TEXT NOT NULL,
    failure_reason TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 1,
    consumer_group TEXT NOT NULL,
    dlq_published_to_kafka INTEGER NOT NULL DEFAULT 0,
    created_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS streaming_window_metrics (
    window_key TEXT PRIMARY KEY,
    window_size_minutes INTEGER NOT NULL,
    window_start_utc TEXT NOT NULL,
    window_end_utc TEXT NOT NULL,
    pipeline_name TEXT NOT NULL DEFAULT 'ALL',
    total_events INTEGER NOT NULL DEFAULT 0,
    pipeline_started_count INTEGER NOT NULL DEFAULT 0,
    pipeline_completed_count INTEGER NOT NULL DEFAULT 0,
    pipeline_failed_count INTEGER NOT NULL DEFAULT 0,
    quality_failed_count INTEGER NOT NULL DEFAULT 0,
    anomaly_count INTEGER NOT NULL DEFAULT 0,
    incident_count INTEGER NOT NULL DEFAULT 0,
    recovery_completed_count INTEGER NOT NULL DEFAULT 0,
    recovery_failed_count INTEGER NOT NULL DEFAULT 0,
    duplicate_count INTEGER NOT NULL DEFAULT 0,
    dlq_count INTEGER NOT NULL DEFAULT 0,
    avg_latency_ms REAL NOT NULL DEFAULT 0.0,
    pipeline_failure_rate REAL NOT NULL DEFAULT 0.0,
    updated_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS streaming_archive_batches (
    batch_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    event_date TEXT NOT NULL,
    file_path TEXT NOT NULL,
    record_count INTEGER NOT NULL DEFAULT 0,
    min_event_timestamp TEXT,
    max_event_timestamp TEXT,
    created_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS streaming_consumer_metrics (
    consumer_run_id TEXT PRIMARY KEY,
    consumer_group TEXT NOT NULL,
    status TEXT NOT NULL,
    processed_count INTEGER NOT NULL DEFAULT 0,
    duplicate_count INTEGER NOT NULL DEFAULT 0,
    failed_count INTEGER NOT NULL DEFAULT 0,
    dlq_routed_count INTEGER NOT NULL DEFAULT 0,
    max_lag_estimate INTEGER,
    avg_latency_ms REAL NOT NULL DEFAULT 0.0,
    started_timestamp TEXT NOT NULL,
    updated_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lakehouse_pipeline_runs (
    spark_run_id TEXT PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    execution_status TEXT NOT NULL,
    spark_version TEXT NOT NULL,
    iceberg_version TEXT NOT NULL,
    master_mode TEXT NOT NULL,
    records_read INTEGER NOT NULL DEFAULT 0,
    records_written INTEGER NOT NULL DEFAULT 0,
    invalid_records INTEGER NOT NULL DEFAULT 0,
    duration_seconds REAL NOT NULL DEFAULT 0.0,
    target_table TEXT NOT NULL,
    snapshot_id TEXT,
    schema_fingerprint TEXT,
    reconciliation_status TEXT,
    execution_provenance TEXT NOT NULL,
    business_data_provenance TEXT NOT NULL,
    details_json TEXT NOT NULL DEFAULT '{}',
    started_timestamp TEXT NOT NULL,
    completed_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lakehouse_table_snapshots (
    record_id TEXT PRIMARY KEY,
    table_name TEXT NOT NULL,
    namespace_name TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    parent_snapshot_id TEXT,
    operation TEXT NOT NULL,
    committed_at TEXT NOT NULL,
    is_current INTEGER NOT NULL DEFAULT 0,
    added_records INTEGER,
    total_records INTEGER,
    added_files INTEGER,
    total_files INTEGER,
    total_size_bytes INTEGER,
    schema_fingerprint TEXT,
    execution_provenance TEXT NOT NULL,
    business_data_provenance TEXT NOT NULL,
    summary_json TEXT NOT NULL DEFAULT '{}',
    recorded_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lakehouse_schema_history (
    evolution_id TEXT PRIMARY KEY,
    table_name TEXT NOT NULL,
    change_type TEXT NOT NULL,
    column_name TEXT NOT NULL,
    column_type TEXT NOT NULL,
    prior_schema_json TEXT NOT NULL DEFAULT '[]',
    new_schema_json TEXT NOT NULL DEFAULT '[]',
    snapshot_id_before TEXT,
    snapshot_id_after TEXT,
    notes TEXT,
    created_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lakehouse_benchmarks (
    benchmark_id TEXT PRIMARY KEY,
    orders_count INTEGER NOT NULL,
    customers_count INTEGER NOT NULL,
    warmup_runs INTEGER NOT NULL,
    measured_trials INTEGER NOT NULL,
    duckdb_avg_seconds REAL NOT NULL,
    duckdb_median_seconds REAL NOT NULL,
    duckdb_throughput_rps REAL NOT NULL,
    spark_avg_seconds REAL NOT NULL,
    spark_median_seconds REAL NOT NULL,
    spark_throughput_rps REAL NOT NULL,
    spark_partitions INTEGER NOT NULL DEFAULT 0,
    duckdb_rows_out INTEGER NOT NULL DEFAULT 0,
    spark_rows_out INTEGER NOT NULL DEFAULT 0,
    reconciliation_passed INTEGER NOT NULL DEFAULT 0,
    peak_python_rss_mb REAL NOT NULL DEFAULT 0.0,
    report_path TEXT,
    details_json TEXT NOT NULL DEFAULT '{}',
    created_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lakehouse_streaming_runs (
    stream_run_id TEXT PRIMARY KEY,
    query_name TEXT NOT NULL,
    consumer_group_id TEXT NOT NULL,
    topics_json TEXT NOT NULL DEFAULT '[]',
    starting_offsets TEXT NOT NULL,
    checkpoint_path TEXT NOT NULL,
    status TEXT NOT NULL,
    accepted_events INTEGER NOT NULL DEFAULT 0,
    rejected_events INTEGER NOT NULL DEFAULT 0,
    duplicate_events INTEGER NOT NULL DEFAULT 0,
    late_events INTEGER NOT NULL DEFAULT 0,
    micro_batches_committed INTEGER NOT NULL DEFAULT 0,
    metrics_rows_written INTEGER NOT NULL DEFAULT 0,
    java_rss_mb REAL NOT NULL DEFAULT 0.0,
    python_rss_mb REAL NOT NULL DEFAULT 0.0,
    kafka_container_mb REAL,
    started_timestamp TEXT NOT NULL,
    ended_timestamp TEXT,
    error_message TEXT,
    details_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS lakehouse_streaming_batches (
    batch_record_id TEXT PRIMARY KEY,
    stream_run_id TEXT NOT NULL,
    query_name TEXT NOT NULL,
    batch_id INTEGER NOT NULL,
    input_rows INTEGER NOT NULL DEFAULT 0,
    accepted_rows INTEGER NOT NULL DEFAULT 0,
    rejected_rows INTEGER NOT NULL DEFAULT 0,
    duplicate_rows INTEGER NOT NULL DEFAULT 0,
    late_rows INTEGER NOT NULL DEFAULT 0,
    duration_seconds REAL NOT NULL DEFAULT 0.0,
    input_rows_per_sec REAL NOT NULL DEFAULT 0.0,
    processed_rows_per_sec REAL NOT NULL DEFAULT 0.0,
    operational_snapshot_id TEXT,
    rejected_snapshot_id TEXT,
    kafka_offsets_json TEXT NOT NULL DEFAULT '{}',
    committed_timestamp TEXT NOT NULL,
    FOREIGN KEY (stream_run_id)
        REFERENCES lakehouse_streaming_runs (stream_run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS lakehouse_streaming_metrics_1m (
    metric_key TEXT PRIMARY KEY,
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    pipeline_name TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_count INTEGER NOT NULL DEFAULT 0,
    failure_count INTEGER NOT NULL DEFAULT 0,
    quality_failure_count INTEGER NOT NULL DEFAULT 0,
    anomaly_count INTEGER NOT NULL DEFAULT 0,
    recovery_success_count INTEGER NOT NULL DEFAULT 0,
    recovery_failure_count INTEGER NOT NULL DEFAULT 0,
    late_event_count INTEGER NOT NULL DEFAULT 0,
    iceberg_snapshot_id TEXT,
    updated_timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lakehouse_streaming_rejected (
    rejection_id TEXT PRIMARY KEY,
    stream_run_id TEXT NOT NULL,
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset INTEGER NOT NULL,
    event_id TEXT,
    event_version TEXT,
    validation_failure_reason TEXT NOT NULL,
    redacted_message_excerpt TEXT NOT NULL,
    rejection_timestamp TEXT NOT NULL,
    stream_batch_id INTEGER NOT NULL
);
"""

POST_MIGRATION_INDEXES_SQL = """
CREATE INDEX IF NOT EXISTS idx_telemetry_kind_pipeline_source_ts
    ON telemetry_observations (observation_kind, pipeline_name, source_type, observation_timestamp);

CREATE INDEX IF NOT EXISTS idx_telemetry_source_run
    ON telemetry_observations (source_run_id);

CREATE INDEX IF NOT EXISTS idx_anomaly_models_pipeline_active
    ON anomaly_models (pipeline_name, training_source_type, is_active, training_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_anomaly_scores_source_anomaly_ts
    ON anomaly_scores (source_type, is_anomaly, detection_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_anomaly_scores_obs_detector_ver
    ON anomaly_scores (observation_id, detector_name, model_version);

CREATE INDEX IF NOT EXISTS idx_anomaly_evaluations_ts
    ON anomaly_evaluations (evaluated_at DESC, pipeline_name);

CREATE INDEX IF NOT EXISTS idx_lineage_datasets_layer
    ON lineage_datasets (storage_layer, dataset_name);

CREATE INDEX IF NOT EXISTS idx_lineage_runs_pipeline_start
    ON lineage_pipeline_runs (pipeline_name, execution_start DESC);

CREATE INDEX IF NOT EXISTS idx_lineage_versions_dataset_ts
    ON lineage_dataset_versions (dataset_id, created_timestamp DESC, version_status);

CREATE INDEX IF NOT EXISTS idx_lineage_edges_nodes
    ON lineage_edges (source_node_id, target_node_id);

CREATE INDEX IF NOT EXISTS idx_lineage_colmap_target
    ON lineage_column_mappings (target_dataset, target_column);

CREATE INDEX IF NOT EXISTS idx_lineage_incident_impacts_incident
    ON lineage_incident_impacts (incident_id, impact_classification);

CREATE INDEX IF NOT EXISTS idx_ai_investigations_incident_ts
    ON ai_investigations (incident_id, created_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_ai_evidence_inv_rank
    ON ai_investigation_evidence (investigation_id, retrieval_rank ASC);

CREATE INDEX IF NOT EXISTS idx_ai_responses_inv
    ON ai_investigation_responses (investigation_id, created_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_rag_docs_type_pipe_inc
    ON rag_documents (document_type, pipeline_name, incident_id);

CREATE INDEX IF NOT EXISTS idx_rag_chunks_doc_seq
    ON rag_chunks (document_id, chunk_sequence ASC);

CREATE INDEX IF NOT EXISTS idx_rag_eval_runs_mode_ts
    ON rag_evaluation_runs (mode, evaluated_at DESC);

CREATE INDEX IF NOT EXISTS idx_recovery_plans_inc_ts
    ON recovery_plans (incident_id, generated_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_recovery_approvals_plan
    ON recovery_approvals (plan_id, approval_status);

CREATE INDEX IF NOT EXISTS idx_recovery_exec_plan_ts
    ON recovery_executions (plan_id, started_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_recovery_exec_inc_ts
    ON recovery_executions (incident_id, started_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_recovery_artifacts_ds_ver
    ON recovery_artifacts (dataset_id, dataset_version_id, created_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_recovery_audit_inc_ts
    ON recovery_audit_events (incident_id, created_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_streaming_outbox_status_ts
    ON streaming_outbox (event_status, created_timestamp ASC);

CREATE INDEX IF NOT EXISTS idx_streaming_processed_type_ts
    ON streaming_processed_events (event_type, event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_streaming_processed_archived
    ON streaming_processed_events (archived, event_timestamp ASC);

CREATE INDEX IF NOT EXISTS idx_streaming_dlq_ts
    ON streaming_dlq (created_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_streaming_window_size_end
    ON streaming_window_metrics (window_size_minutes, window_end_utc DESC);

CREATE INDEX IF NOT EXISTS idx_lakehouse_runs_pipe_ts
    ON lakehouse_pipeline_runs (pipeline_name, completed_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_lakehouse_snapshots_table_ts
    ON lakehouse_table_snapshots (table_name, committed_at DESC);

CREATE INDEX IF NOT EXISTS idx_lakehouse_schema_table_ts
    ON lakehouse_schema_history (table_name, created_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_lakehouse_benchmarks_ts
    ON lakehouse_benchmarks (created_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_lakehouse_stream_runs_ts
    ON lakehouse_streaming_runs (started_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_lakehouse_stream_batches_run_ts
    ON lakehouse_streaming_batches (stream_run_id, committed_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_lakehouse_stream_metrics_end
    ON lakehouse_streaming_metrics_1m (window_end DESC, pipeline_name);
"""


def check_fts5_available(conn: sqlite3.Connection) -> bool:
    """Verify whether the current SQLite build supports FTS5 virtual tables."""
    try:
        conn.execute(
            "CREATE VIRTUAL TABLE IF NOT EXISTS rag_chunks_fts USING fts5("
            "chunk_id UNINDEXED, document_id UNINDEXED, document_type UNINDEXED, "
            "pipeline_name UNINDEXED, incident_id UNINDEXED, chunk_text"
            ");"
        )
        return True
    except sqlite3.OperationalError:
        return False


@contextmanager
def sqlite_connection(db_path: Path) -> Iterator[sqlite3.Connection]:
    """Yield a configured SQLite connection with foreign keys and WAL mode."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA busy_timeout = 5000;")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


_COLUMN_MIGRATIONS: dict[str, list[tuple[str, str]]] = {
    "telemetry_observations": [
        ("source_run_id", "TEXT"),
        ("is_complete_day", "INTEGER NOT NULL DEFAULT 1"),
        ("completeness_reason", "TEXT"),
        ("source_coverage_hours", "REAL"),
        ("timezone_name", "TEXT NOT NULL DEFAULT 'UTC'"),
        ("execution_provenance", "TEXT NOT NULL DEFAULT 'SIMULATED_TELEMETRY'"),
        ("business_data_provenance", "TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO'"),
    ],
    "anomaly_models": [
        ("calibration_observation_count", "INTEGER NOT NULL DEFAULT 0"),
        ("calibration_window_start", "TEXT"),
        ("calibration_window_end", "TEXT"),
        ("holdout_window_start", "TEXT"),
        ("holdout_window_end", "TEXT"),
        ("execution_provenance", "TEXT NOT NULL DEFAULT 'SIMULATED_TELEMETRY'"),
        ("business_data_provenance", "TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO'"),
        ("target_false_positive_rate", "REAL"),
        ("observed_calibration_fpr", "REAL"),
        ("calibration_status", "TEXT NOT NULL DEFAULT 'CALIBRATED'"),
    ],
    "anomaly_scores": [
        ("detector_status", "TEXT NOT NULL DEFAULT 'SCORED'"),
        ("detector_operational_status", "TEXT NOT NULL DEFAULT 'ACTIVE'"),
        ("observed_value", "REAL"),
        ("expected_value", "REAL"),
        ("percentage_deviation", "REAL"),
        ("execution_provenance", "TEXT NOT NULL DEFAULT 'SIMULATED_TELEMETRY'"),
        ("business_data_provenance", "TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO'"),
    ],
    "anomaly_evaluations": [
        ("training_observation_count", "INTEGER NOT NULL DEFAULT 0"),
        ("calibration_observation_count", "INTEGER NOT NULL DEFAULT 0"),
        ("false_positive_rate", "REAL"),
        ("normal_count", "INTEGER NOT NULL DEFAULT 0"),
        ("target_false_positive_rate", "REAL"),
        ("observed_calibration_fpr", "REAL"),
        ("calibration_status", "TEXT NOT NULL DEFAULT 'CALIBRATED'"),
        ("detector_operational_status", "TEXT NOT NULL DEFAULT 'ACTIVE'"),
        ("execution_provenance", "TEXT NOT NULL DEFAULT 'SIMULATED_TELEMETRY'"),
        ("business_data_provenance", "TEXT NOT NULL DEFAULT 'SYNTHETIC_DEMO'"),
    ],
    "lineage_incident_impacts": [
        ("operational_status", "TEXT NOT NULL DEFAULT 'NONE'"),
        ("dataset_validity", "TEXT"),
        ("is_stale", "INTEGER NOT NULL DEFAULT 0"),
        ("preserved_valid_version_id", "TEXT"),
    ],
    "incidents": [
        ("recovery_state", "TEXT NOT NULL DEFAULT 'OPEN'"),
    ],
}


_SAFE_SQLITE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _apply_safe_migrations(conn: sqlite3.Connection) -> None:
    """Safely add Phase 2.1/2.2 columns to existing SQLite databases without losing data."""
    for table_name, columns in _COLUMN_MIGRATIONS.items():
        if not _SAFE_SQLITE_IDENT_RE.match(table_name):
            raise ValueError(f"Invalid SQLite migration table identifier: '{table_name}'")
        existing_cols = {
            str(row["name"])
            for row in conn.execute(f"PRAGMA table_info({table_name})").fetchall()
        }
        for col_name, col_def in columns:
            if not _SAFE_SQLITE_IDENT_RE.match(col_name):
                raise ValueError(f"Invalid SQLite migration column identifier: '{col_name}'")
            if col_name not in existing_cols:
                conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_def};")

    # Backfill provenance on legacy Phase 2 / 2.1 LIVE rows without overwriting custom values
    conn.execute(
        """
        UPDATE telemetry_observations
        SET execution_provenance = 'OBSERVED_LOCAL_EXECUTION'
        WHERE source_type = 'LIVE' AND execution_provenance = 'SIMULATED_TELEMETRY';
        """
    )
    conn.execute(
        """
        UPDATE anomaly_models
        SET execution_provenance = 'OBSERVED_LOCAL_EXECUTION'
        WHERE training_source_type = 'LIVE' AND execution_provenance = 'SIMULATED_TELEMETRY';
        """
    )
    conn.execute(
        """
        UPDATE anomaly_scores
        SET execution_provenance = 'OBSERVED_LOCAL_EXECUTION'
        WHERE source_type = 'LIVE' AND execution_provenance = 'SIMULATED_TELEMETRY';
        """
    )


def initialize_database(db_path: Path) -> None:
    """Create metadata tables and indexes if they do not exist, and apply migrations."""
    with sqlite_connection(db_path) as conn:
        conn.executescript(SCHEMA_SQL)
        _apply_safe_migrations(conn)
        conn.executescript(POST_MIGRATION_INDEXES_SQL)
        check_fts5_available(conn)
