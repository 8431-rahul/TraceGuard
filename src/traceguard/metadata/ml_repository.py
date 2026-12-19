"""Parameterized SQLite repository for Phase 2 telemetry, models, scores, and evaluations."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from traceguard.metadata.database import initialize_database, sqlite_connection


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


class TelemetryObservationRecord(BaseModel):
    """Unified operational or business telemetry row (SIMULATED or LIVE)."""

    observation_id: str
    observation_kind: str  # PIPELINE | BUSINESS
    pipeline_name: str | None = None
    observation_timestamp: str
    observation_date: str
    source_type: str  # SIMULATED | LIVE
    scenario_name: str = "normal"
    anomaly_label: int | None = None
    source_run_id: str | None = None
    execution_duration_seconds: float | None = None
    records_read: int | None = None
    records_written: int | None = None
    invalid_records: int | None = None
    null_percentage: float | None = None
    duplicate_percentage: float | None = None
    records_per_second: float | None = None
    throughput: float | None = None
    output_input_ratio: float | None = None
    quality_failure_count: int | None = None
    schema_change_indicator: int | None = None
    total_orders: int | None = None
    total_revenue: float | None = None
    average_order_value: float | None = None
    failed_orders: int | None = None
    revenue_change_percentage: float | None = None
    order_volume_change_percentage: float | None = None
    is_complete_day: int = 1
    completeness_reason: str | None = None
    source_coverage_hours: float | None = None
    timezone_name: str = "UTC"
    execution_provenance: str = "SIMULATED_TELEMETRY"
    business_data_provenance: str = "SYNTHETIC_DEMO"
    metadata: dict[str, Any] = Field(default_factory=dict)


class AnomalyModelRecord(BaseModel):
    """Metadata record for a trained ML or statistical model artifact."""

    model_id: str
    pipeline_name: str
    model_version: str
    algorithm: str
    training_timestamp: str
    training_source_type: str = "SIMULATED"
    execution_provenance: str = "SIMULATED_TELEMETRY"
    business_data_provenance: str = "SYNTHETIC_DEMO"
    training_observation_count: int = 0
    calibration_observation_count: int = 0
    training_window_start: str | None = None
    training_window_end: str | None = None
    calibration_window_start: str | None = None
    calibration_window_end: str | None = None
    holdout_window_start: str | None = None
    holdout_window_end: str | None = None
    calibration_threshold: float | None = None
    target_false_positive_rate: float | None = None
    observed_calibration_fpr: float | None = None
    calibration_status: str = "CALIBRATED"
    features: list[str] = Field(default_factory=list)
    hyperparameters: dict[str, Any] = Field(default_factory=dict)
    artifact_path: str | None = None
    status: str = "TRAINED"
    status_message: str | None = None
    is_active: int = 1


class AnomalyScoreRecord(BaseModel):
    """Detected anomaly or scoring result for a single telemetry observation."""

    anomaly_id: str
    observation_id: str
    pipeline_name: str | None = None
    detector_name: str
    model_version: str
    anomaly_score: float
    configured_threshold: float
    severity: str
    anomaly_type: str
    is_anomaly: int
    detector_status: str = "SCORED"
    detector_operational_status: str = "ACTIVE"
    observed_value: float | None = None
    expected_value: float | None = None
    percentage_deviation: float | None = None
    detection_timestamp: str
    contributing_signals: list[dict[str, Any]] = Field(default_factory=list)
    observed_metrics: dict[str, Any] = Field(default_factory=dict)
    baseline_metrics: dict[str, Any] = Field(default_factory=dict)
    explanation: str
    recommended_investigation: str
    detection_source: str
    source_type: str
    execution_provenance: str = "SIMULATED_TELEMETRY"
    business_data_provenance: str = "SYNTHETIC_DEMO"
    incident_id: str | None = None


class AnomalyEvaluationRecord(BaseModel):
    """Chronological holdout evaluation metrics for a detector/model."""

    evaluation_id: str
    pipeline_name: str
    detector_name: str
    model_version: str
    dataset_type: str
    train_period: str | None = None
    test_period: str | None = None
    training_observation_count: int = 0
    calibration_observation_count: int = 0
    total_test_observations: int
    positive_count: int
    normal_count: int = 0
    true_positives: int
    true_negatives: int
    false_positives: int
    false_negatives: int
    precision_score: float | None = None
    recall_score: float | None = None
    f1_score: float | None = None
    false_positive_rate: float | None = None
    target_false_positive_rate: float | None = None
    observed_calibration_fpr: float | None = None
    calibration_status: str = "CALIBRATED"
    detector_operational_status: str = "ACTIVE"
    execution_provenance: str = "SIMULATED_TELEMETRY"
    business_data_provenance: str = "SYNTHETIC_DEMO"
    roc_auc: float | None = None
    pr_auc: float | None = None
    confusion_matrix: list[list[int]] = Field(default_factory=list)
    notes: str | None = None
    evaluated_at: str


class AnomalyMetadataRepository:
    """SQLite repository for Phase 2 telemetry, ML models, scores, and evaluations."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        initialize_database(self.db_path)

    def clear_simulated_telemetry(self) -> int:
        """Delete only SIMULATED telemetry observations (and cascading simulated scores)."""
        with sqlite_connection(self.db_path) as conn:
            cur = conn.execute(
                "DELETE FROM telemetry_observations WHERE source_type = 'SIMULATED'"
            )
            return int(cur.rowcount or 0)

    def clear_live_business_telemetry(self) -> int:
        """Delete stale LIVE BUSINESS telemetry rows before syncing fresh Gold snapshot."""
        with sqlite_connection(self.db_path) as conn:
            cur = conn.execute(
                """
                DELETE FROM telemetry_observations
                WHERE source_type = 'LIVE' AND observation_kind = 'BUSINESS'
                """
            )
            return int(cur.rowcount or 0)

    def upsert_telemetry_observations(
        self,
        observations: list[TelemetryObservationRecord],
    ) -> int:
        """Insert or update telemetry observations in SQLite."""
        if not observations:
            return 0
        now = _utc_now_iso()
        sql = """
            INSERT INTO telemetry_observations (
                observation_id, observation_kind, pipeline_name, observation_timestamp,
                observation_date, source_type, scenario_name, anomaly_label, source_run_id,
                execution_duration_seconds, records_read, records_written, invalid_records,
                null_percentage, duplicate_percentage, records_per_second, throughput,
                output_input_ratio, quality_failure_count, schema_change_indicator,
                total_orders, total_revenue, average_order_value, failed_orders,
                revenue_change_percentage, order_volume_change_percentage,
                is_complete_day, completeness_reason, source_coverage_hours, timezone_name,
                execution_provenance, business_data_provenance, metadata_json, created_at
            )
            VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            ON CONFLICT(observation_id) DO UPDATE SET
                scenario_name = excluded.scenario_name,
                anomaly_label = excluded.anomaly_label,
                execution_duration_seconds = excluded.execution_duration_seconds,
                records_read = excluded.records_read,
                records_written = excluded.records_written,
                invalid_records = excluded.invalid_records,
                null_percentage = excluded.null_percentage,
                duplicate_percentage = excluded.duplicate_percentage,
                records_per_second = excluded.records_per_second,
                throughput = excluded.throughput,
                output_input_ratio = excluded.output_input_ratio,
                quality_failure_count = excluded.quality_failure_count,
                schema_change_indicator = excluded.schema_change_indicator,
                total_orders = excluded.total_orders,
                total_revenue = excluded.total_revenue,
                average_order_value = excluded.average_order_value,
                failed_orders = excluded.failed_orders,
                revenue_change_percentage = excluded.revenue_change_percentage,
                order_volume_change_percentage = excluded.order_volume_change_percentage,
                is_complete_day = excluded.is_complete_day,
                completeness_reason = excluded.completeness_reason,
                source_coverage_hours = excluded.source_coverage_hours,
                timezone_name = excluded.timezone_name,
                execution_provenance = excluded.execution_provenance,
                business_data_provenance = excluded.business_data_provenance,
                metadata_json = excluded.metadata_json
        """
        with sqlite_connection(self.db_path) as conn:
            for obs in observations:
                conn.execute(
                    sql,
                    (
                        obs.observation_id,
                        obs.observation_kind,
                        obs.pipeline_name,
                        obs.observation_timestamp,
                        obs.observation_date,
                        obs.source_type,
                        obs.scenario_name,
                        obs.anomaly_label,
                        obs.source_run_id,
                        obs.execution_duration_seconds,
                        obs.records_read,
                        obs.records_written,
                        obs.invalid_records,
                        obs.null_percentage,
                        obs.duplicate_percentage,
                        obs.records_per_second,
                        obs.throughput,
                        obs.output_input_ratio,
                        obs.quality_failure_count,
                        obs.schema_change_indicator,
                        obs.total_orders,
                        obs.total_revenue,
                        obs.average_order_value,
                        obs.failed_orders,
                        obs.revenue_change_percentage,
                        obs.order_volume_change_percentage,
                        obs.is_complete_day,
                        obs.completeness_reason,
                        obs.source_coverage_hours,
                        obs.timezone_name,
                        obs.execution_provenance,
                        obs.business_data_provenance,
                        json.dumps(obs.metadata),
                        now,
                    ),
                )
        return len(observations)

    def list_telemetry_observations(
        self,
        *,
        observation_kind: str | None = None,
        pipeline_name: str | None = None,
        source_type: str | None = None,
        ascending: bool = True,
        limit: int = 5000,
    ) -> list[dict[str, Any]]:
        """Query telemetry observations ordered chronologically or newest-first."""
        clauses: list[str] = []
        params: list[Any] = []
        if observation_kind:
            clauses.append("observation_kind = ?")
            params.append(observation_kind)
        if pipeline_name:
            clauses.append("pipeline_name = ?")
            params.append(pipeline_name)
        if source_type:
            clauses.append("source_type = ?")
            params.append(source_type)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        order_dir = "ASC" if ascending else "DESC"
        sql = f"""
            SELECT * FROM telemetry_observations
            {where_sql}
            ORDER BY observation_timestamp {order_dir}
            LIMIT ?
        """
        params.append(limit)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()

        results: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            raw_meta = item.get("metadata_json")
            item["metadata"] = json.loads(raw_meta) if raw_meta else {}
            results.append(item)
        return results

    def save_anomaly_model(self, model: AnomalyModelRecord) -> None:
        """Persist a source-specific trained or insufficient-data model record."""
        with sqlite_connection(self.db_path) as conn:
            if model.is_active == 1 and model.status == "TRAINED":
                conn.execute(
                    """
                    UPDATE anomaly_models
                    SET is_active = 0
                    WHERE pipeline_name = ?
                      AND algorithm = ?
                      AND training_source_type = ?
                      AND is_active = 1
                    """,
                    (model.pipeline_name, model.algorithm, model.training_source_type),
                )
            conn.execute(
                """
                INSERT INTO anomaly_models (
                    model_id, pipeline_name, model_version, algorithm, training_timestamp,
                    training_source_type, execution_provenance, business_data_provenance,
                    training_observation_count, calibration_observation_count,
                    training_window_start, training_window_end, calibration_window_start,
                    calibration_window_end, holdout_window_start, holdout_window_end,
                    calibration_threshold, target_false_positive_rate, observed_calibration_fpr,
                    calibration_status, features_json, hyperparameters_json, artifact_path,
                    status, status_message, is_active
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                """,
                (
                    model.model_id,
                    model.pipeline_name,
                    model.model_version,
                    model.algorithm,
                    model.training_timestamp,
                    model.training_source_type,
                    model.execution_provenance,
                    model.business_data_provenance,
                    model.training_observation_count,
                    model.calibration_observation_count,
                    model.training_window_start,
                    model.training_window_end,
                    model.calibration_window_start,
                    model.calibration_window_end,
                    model.holdout_window_start,
                    model.holdout_window_end,
                    model.calibration_threshold,
                    model.target_false_positive_rate,
                    model.observed_calibration_fpr,
                    model.calibration_status,
                    json.dumps(model.features),
                    json.dumps(model.hyperparameters),
                    model.artifact_path,
                    model.status,
                    model.status_message,
                    model.is_active,
                ),
            )

    def get_active_model(
        self,
        pipeline_name: str,
        algorithm: str = "isolation_forest",
        *,
        source_type: str = "SIMULATED",
    ) -> dict[str, Any] | None:
        """Return the latest active trained model metadata scoped strictly by source_type."""
        sql = """
            SELECT * FROM anomaly_models
            WHERE pipeline_name = ?
              AND algorithm = ?
              AND training_source_type = ?
              AND is_active = 1
              AND status = 'TRAINED'
            ORDER BY training_timestamp DESC
            LIMIT 1
        """
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(sql, (pipeline_name, algorithm, source_type.upper())).fetchone()
        if row is None:
            return None
        return self._decode_model_row(dict(row))

    def list_anomaly_models(self, limit: int = 100) -> list[dict[str, Any]]:
        """List all recorded model training records newest-first."""
        sql = """
            SELECT * FROM anomaly_models
            ORDER BY training_timestamp DESC
            LIMIT ?
        """
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, (limit,)).fetchall()
        return [self._decode_model_row(dict(r)) for r in rows]

    @staticmethod
    def _decode_model_row(item: dict[str, Any]) -> dict[str, Any]:
        item["features"] = json.loads(item["features_json"]) if item.get("features_json") else []
        item["hyperparameters"] = (
            json.loads(item["hyperparameters_json"]) if item.get("hyperparameters_json") else {}
        )
        return item

    def upsert_anomaly_scores(self, scores: list[AnomalyScoreRecord]) -> int:
        """Persist anomaly detection results while avoiding duplicates per observation/model."""
        if not scores:
            return 0
        sql_check = """
            SELECT anomaly_id, incident_id FROM anomaly_scores
            WHERE observation_id = ? AND detector_name = ? AND model_version = ?
            LIMIT 1
        """
        sql_insert = """
            INSERT INTO anomaly_scores (
                anomaly_id, observation_id, pipeline_name, detector_name, model_version,
                anomaly_score, configured_threshold, severity, anomaly_type, is_anomaly,
                detector_status, detector_operational_status, observed_value, expected_value,
                percentage_deviation, detection_timestamp, contributing_signals_json,
                observed_metrics_json, baseline_metrics_json, explanation,
                recommended_investigation, detection_source, source_type,
                execution_provenance, business_data_provenance, incident_id
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        sql_update = """
            UPDATE anomaly_scores
            SET
                anomaly_score = ?,
                configured_threshold = ?,
                severity = ?,
                anomaly_type = ?,
                is_anomaly = ?,
                detector_status = ?,
                detector_operational_status = ?,
                observed_value = ?,
                expected_value = ?,
                percentage_deviation = ?,
                detection_timestamp = ?,
                contributing_signals_json = ?,
                observed_metrics_json = ?,
                baseline_metrics_json = ?,
                explanation = ?,
                recommended_investigation = ?,
                execution_provenance = ?,
                business_data_provenance = ?,
                incident_id = COALESCE(?, incident_id)
            WHERE anomaly_id = ?
        """
        inserted_or_updated = 0
        with sqlite_connection(self.db_path) as conn:
            for sc in scores:
                existing = conn.execute(
                    sql_check, (sc.observation_id, sc.detector_name, sc.model_version)
                ).fetchone()
                if existing is not None:
                    conn.execute(
                        sql_update,
                        (
                            sc.anomaly_score,
                            sc.configured_threshold,
                            sc.severity,
                            sc.anomaly_type,
                            sc.is_anomaly,
                            sc.detector_status,
                            sc.detector_operational_status,
                            sc.observed_value,
                            sc.expected_value,
                            sc.percentage_deviation,
                            sc.detection_timestamp,
                            json.dumps(sc.contributing_signals),
                            json.dumps(sc.observed_metrics),
                            json.dumps(sc.baseline_metrics),
                            sc.explanation,
                            sc.recommended_investigation,
                            sc.execution_provenance,
                            sc.business_data_provenance,
                            sc.incident_id,
                            existing["anomaly_id"],
                        ),
                    )
                else:
                    conn.execute(
                        sql_insert,
                        (
                            sc.anomaly_id,
                            sc.observation_id,
                            sc.pipeline_name,
                            sc.detector_name,
                            sc.model_version,
                            sc.anomaly_score,
                            sc.configured_threshold,
                            sc.severity,
                            sc.anomaly_type,
                            sc.is_anomaly,
                            sc.detector_status,
                            sc.detector_operational_status,
                            sc.observed_value,
                            sc.expected_value,
                            sc.percentage_deviation,
                            sc.detection_timestamp,
                            json.dumps(sc.contributing_signals),
                            json.dumps(sc.observed_metrics),
                            json.dumps(sc.baseline_metrics),
                            sc.explanation,
                            sc.recommended_investigation,
                            sc.detection_source,
                            sc.source_type,
                            sc.execution_provenance,
                            sc.business_data_provenance,
                            sc.incident_id,
                        ),
                    )
                inserted_or_updated += 1
        return inserted_or_updated

    def find_existing_incident_id(
        self,
        *,
        observation_id: str,
        detector_name: str,
        model_version: str | None = None,
    ) -> str | None:
        """Return an existing incident_id for the same observation and detector."""
        if model_version is not None:
            sql = """
                SELECT incident_id FROM anomaly_scores
                WHERE observation_id = ?
                  AND detector_name = ?
                  AND model_version = ?
                  AND incident_id IS NOT NULL
                LIMIT 1
            """
            params: tuple[Any, ...] = (observation_id, detector_name, model_version)
        else:
            sql = """
                SELECT incident_id FROM anomaly_scores
                WHERE observation_id = ?
                  AND detector_name = ?
                  AND incident_id IS NOT NULL
                LIMIT 1
            """
            params = (observation_id, detector_name)
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(sql, params).fetchone()
        return str(row["incident_id"]) if row and row["incident_id"] else None

    def list_anomaly_scores(
        self,
        *,
        source_type: str | None = None,
        anomalies_only: bool = True,
        pipeline_name: str | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        """Query stored anomaly score records newest-first."""
        clauses: list[str] = []
        params: list[Any] = []
        if source_type:
            clauses.append("s.source_type = ?")
            params.append(source_type)
        if anomalies_only:
            clauses.append("s.is_anomaly = 1")
        if pipeline_name:
            clauses.append("s.pipeline_name = ?")
            params.append(pipeline_name)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"""
            SELECT s.*, t.observation_timestamp, t.observation_date, t.scenario_name,
                   t.source_run_id
            FROM anomaly_scores AS s
            LEFT JOIN telemetry_observations AS t ON s.observation_id = t.observation_id
            {where_sql}
            ORDER BY s.detection_timestamp DESC, t.observation_timestamp DESC
            LIMIT ?
        """
        params.append(limit)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()

        results: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["contributing_signals"] = json.loads(
                item["contributing_signals_json"] or "[]"
            )
            item["observed_metrics"] = json.loads(item["observed_metrics_json"] or "{}")
            item["baseline_metrics"] = json.loads(item["baseline_metrics_json"] or "{}")
            results.append(item)
        return results

    def save_anomaly_evaluations(self, evaluations: list[AnomalyEvaluationRecord]) -> None:
        """Persist evaluation run benchmark results."""
        if not evaluations:
            return
        sql = """
            INSERT INTO anomaly_evaluations (
                evaluation_id, pipeline_name, detector_name, model_version, dataset_type,
                train_period, test_period, training_observation_count,
                calibration_observation_count, total_test_observations, positive_count,
                normal_count, true_positives, true_negatives, false_positives, false_negatives,
                precision_score, recall_score, f1_score, false_positive_rate,
                target_false_positive_rate, observed_calibration_fpr, calibration_status,
                detector_operational_status, execution_provenance, business_data_provenance,
                roc_auc, pr_auc, confusion_matrix_json, notes, evaluated_at
            )
            VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
        """
        with sqlite_connection(self.db_path) as conn:
            for ev in evaluations:
                conn.execute(
                    sql,
                    (
                        ev.evaluation_id,
                        ev.pipeline_name,
                        ev.detector_name,
                        ev.model_version,
                        ev.dataset_type,
                        ev.train_period,
                        ev.test_period,
                        ev.training_observation_count,
                        ev.calibration_observation_count,
                        ev.total_test_observations,
                        ev.positive_count,
                        ev.normal_count,
                        ev.true_positives,
                        ev.true_negatives,
                        ev.false_positives,
                        ev.false_negatives,
                        ev.precision_score,
                        ev.recall_score,
                        ev.f1_score,
                        ev.false_positive_rate,
                        ev.target_false_positive_rate,
                        ev.observed_calibration_fpr,
                        ev.calibration_status,
                        ev.detector_operational_status,
                        ev.execution_provenance,
                        ev.business_data_provenance,
                        ev.roc_auc,
                        ev.pr_auc,
                        json.dumps(ev.confusion_matrix),
                        ev.notes,
                        ev.evaluated_at,
                    ),
                )

    def list_anomaly_evaluations(self, limit: int = 100) -> list[dict[str, Any]]:
        """Return latest model evaluation records."""
        sql = """
            SELECT * FROM anomaly_evaluations
            ORDER BY evaluated_at DESC
            LIMIT ?
        """
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, (limit,)).fetchall()
        results: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["confusion_matrix"] = json.loads(item["confusion_matrix_json"] or "[]")
            results.append(item)
        return results

    def save_anomaly_configuration(
        self,
        config_name: str,
        config_version: str,
        config_dict: dict[str, Any],
    ) -> None:
        """Persist or update the active anomaly detection configuration snapshot."""
        now = _utc_now_iso()
        sql = """
            INSERT INTO anomaly_configurations (
                config_id, config_name, config_version, config_json, updated_at
            )
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(config_name) DO UPDATE SET
                config_version = excluded.config_version,
                config_json = excluded.config_json,
                updated_at = excluded.updated_at
        """
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                sql,
                (
                    f"cfg-{uuid.uuid4().hex[:8]}",
                    config_name,
                    config_version,
                    json.dumps(config_dict),
                    now,
                ),
            )
