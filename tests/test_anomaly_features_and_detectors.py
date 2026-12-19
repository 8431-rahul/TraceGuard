"""Tests for telemetry generation, feature engineering, ML, statistical, and business detectors."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from traceguard.anomaly_detection.business_metrics import (
    BusinessMetricsDetector,
    extract_live_business_observations,
)
from traceguard.anomaly_detection.features import (
    engineer_operational_features,
    validate_feature_list,
)
from traceguard.anomaly_detection.isolation_forest import IsolationForestEngine
from traceguard.anomaly_detection.statistical import StatisticalDetector
from traceguard.anomaly_detection.telemetry_generator import (
    generate_and_store_history,
    generate_business_telemetry,
    generate_operational_telemetry,
)
from traceguard.config.loader import TraceGuardConfig
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.metadata.ml_repository import (
    AnomalyMetadataRepository,
    TelemetryObservationRecord,
)
from traceguard.metadata.repository import MetadataRepository
from traceguard.pipelines.runner import run_all_pipelines


def test_historical_telemetry_determinism_and_isolation(
    isolated_workspace: TraceGuardConfig,
) -> None:
    obs_a = generate_operational_telemetry(days=60, seed=42, train_ratio=0.65)
    obs_b = generate_operational_telemetry(days=60, seed=42, train_ratio=0.65)
    assert [o.model_dump() for o in obs_a] == [o.model_dump() for o in obs_b]

    biz_a = generate_business_telemetry(days=60, seed=42, train_ratio=0.65)
    assert len(biz_a) == 60
    assert any(b.anomaly_label == 1 for b in biz_a)

    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)
    meta_repo = MetadataRepository(isolated_workspace.storage.metadata_db)

    summary = generate_and_store_history(ml_repo, days=60, seed=42)
    assert summary.pipeline_observations == 180
    assert summary.business_observations == 60
    # Simulated rows must never appear in Phase 1 pipeline_runs
    assert meta_repo.list_runs() == []

    # Live observation remains preserved when simulated history is regenerated
    ml_repo.upsert_telemetry_observations(
        [
            TelemetryObservationRecord(
                observation_id="live-op-run-keep",
                observation_kind="PIPELINE",
                pipeline_name="orders_ingestion",
                observation_timestamp="2026-12-11T10:00:00+00:00",
                observation_date="2026-12-11",
                source_type="LIVE",
                records_read=30000,
                records_written=30000,
                execution_duration_seconds=1.1,
            )
        ]
    )
    generate_and_store_history(ml_repo, days=60, seed=99, replace_existing_simulated=True)
    live_rows = ml_repo.list_telemetry_observations(source_type="LIVE")
    assert len(live_rows) == 1
    assert live_rows[0]["observation_id"] == "live-op-run-keep"


def test_feature_engineering_handles_missing_zero_variance_and_leakage() -> None:
    with pytest.raises(ValueError, match="Forbidden label"):
        validate_feature_list(["log_records_read", "anomaly_label"])

    df = pd.DataFrame(
        [
            {
                "observation_id": "o1",
                "observation_timestamp": "2026-12-01T00:00:00+00:00",
                "records_read": 1000,
                "records_written": 1000,
                "execution_duration_seconds": 1.0,
                "invalid_records": 0,
                "null_percentage": 0.0,
                "duplicate_percentage": 0.0,
                "quality_failure_count": 0,
                "schema_change_indicator": 0,
                "anomaly_label": 0,
            },
            {
                "observation_id": "o2",
                "observation_timestamp": "2026-12-02T00:00:00+00:00",
                "records_read": 0,
                "records_written": 0,
                "execution_duration_seconds": 0.0,
                "invalid_records": None,
                "null_percentage": np.inf,
                "duplicate_percentage": np.nan,
                "quality_failure_count": None,
                "schema_change_indicator": 0,
                "anomaly_label": 1,
            },
            {
                "observation_id": "o3",
                "observation_timestamp": "2026-12-03T00:00:00+00:00",
                "records_read": 1000,
                "records_written": 1000,
                "execution_duration_seconds": 1.0,
                "invalid_records": 0,
                "null_percentage": 0.0,
                "duplicate_percentage": 0.0,
                "quality_failure_count": 0,
                "schema_change_indicator": 0,
                "anomaly_label": 0,
            },
        ]
    )

    feats = engineer_operational_features(df)
    assert "anomaly_label" not in feats.columns
    assert np.isfinite(feats.to_numpy()).all()
    # Past-only check: row 0 has 0% change regardless of row 1 being 0 records
    assert feats.loc[0, "records_read_change_percentage"] == 0.0
    assert feats.loc[1, "output_input_ratio"] == 0.0


def test_isolation_forest_normal_training_insufficient_data_and_persistence(
    isolated_workspace: TraceGuardConfig,
) -> None:
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)
    engine = IsolationForestEngine(
        isolated_workspace.anomaly_config,
        isolated_workspace.storage.models_dir,
    )

    # Insufficient data safeguard
    tiny_obs = generate_operational_telemetry(days=20, seed=42, train_ratio=0.65)
    tiny_rows = [o.model_dump() for o in tiny_obs if o.pipeline_name == "orders_ingestion"]
    tiny_df = pd.DataFrame(tiny_rows)
    outcome_small = engine.train_pipeline_model("orders_ingestion", tiny_df, ml_repo)
    assert outcome_small.status == "INSUFFICIENT_DATA"
    assert outcome_small.artifact_path is None
    assert ml_repo.get_active_model("orders_ingestion") is None

    # Sufficient history (365 days -> 219 train, 73 cal, 73 holdout) -> trains & persists .joblib
    generate_and_store_history(
        ml_repo,
        days=365,
        seed=42,
        train_ratio=0.60,
        calibration_ratio=0.20,
    )
    orders_rows = ml_repo.list_telemetry_observations(
        observation_kind="PIPELINE",
        pipeline_name="orders_ingestion",
        source_type="SIMULATED",
        ascending=True,
    )
    orders_df = pd.DataFrame(orders_rows)
    sim_cfg = isolated_workspace.anomaly_config.simulation
    train_end = int(len(orders_df) * sim_cfg.train_ratio)
    cal_end = train_end + int(len(orders_df) * sim_cfg.calibration_ratio)
    expected_normal_train = int((orders_df.iloc[:train_end]["anomaly_label"] == 0).sum())

    outcome = engine.train_pipeline_model("orders_ingestion", orders_df, ml_repo)
    assert outcome.status == "TRAINED"
    assert outcome.artifact_path is not None and outcome.artifact_path.is_file()
    assert outcome.model_record.training_observation_count == expected_normal_train
    assert outcome.model_record.calibration_observation_count >= 30

    # Persisted bundle reloads cleanly and scores holdout
    holdout_indices = list(range(cal_end, len(orders_df)))
    scores = engine.score_observations(
        "orders_ingestion",
        orders_df,
        ml_repo,
        source_type="SIMULATED",
        target_indices=holdout_indices,
    )
    assert len(scores) == len(holdout_indices)
    assert any(s.is_anomaly for s in scores)


def test_statistical_detector_zero_variance_and_anomaly_detection(
    isolated_workspace: TraceGuardConfig,
) -> None:
    detector = StatisticalDetector(isolated_workspace.anomaly_config.statistical_detector)
    rows = []
    for day in range(20):
        rows.append(
            {
                "observation_id": f"zv-{day}",
                "observation_timestamp": f"2026-11-{day + 1:02d}T00:00:00+00:00",
                "execution_duration_seconds": 1.0,
                "records_read": 5000,
                "records_written": 5000,
                "null_percentage": 0.0,
                "duplicate_percentage": 0.0,
                "records_per_second": 5000.0,
                "output_input_ratio": 1.0,
            }
        )
    # Inject a silent 40% volume drop on day 19 while duration stays normal
    rows[-1]["records_read"] = 3000
    rows[-1]["records_written"] = 3000
    rows[-1]["records_per_second"] = 3000.0

    results = detector.score_dataframe(pd.DataFrame(rows), pipeline_name="customers_ingestion")
    assert all(not r.is_anomaly for r in results[:-1])
    assert results[-1].is_anomaly is True
    assert results[-1].anomaly_type in {"VOLUME_DROP", "THROUGHPUT_ANOMALY"}


def test_business_metrics_detector_and_live_gold_extraction(
    isolated_workspace: TraceGuardConfig,
) -> None:
    # 1. Test on simulated business series with strict warm-up & no future leakage
    biz_obs = generate_business_telemetry(
        days=180, seed=42, train_ratio=0.60, calibration_ratio=0.20
    )
    biz_df = pd.DataFrame([o.model_dump() for o in biz_obs])
    detector = BusinessMetricsDetector(
        isolated_workspace.anomaly_config.business_metrics_detector
    )
    results = detector.score_dataframe(biz_df)
    assert len(results) == 180
    # Warm-up window has 0 false anomalies
    assert all(not r.is_anomaly for r in results[:14])
    expected_biz_types = {
        "REVENUE_ANOMALY",
        "ORDER_VOLUME_ANOMALY",
        "AOV_ANOMALY",
        "FAILED_ORDERS_ANOMALY",
    }
    assert any(r.is_anomaly and r.anomaly_type in expected_biz_types for r in results)

    # 2. Test extraction from live Gold Parquet via DuckDB
    isolated_workspace.quality_config.datasets["customers"].record_count.warning_min = 40
    isolated_workspace.quality_config.datasets["customers"].record_count.fail_min = 30
    isolated_workspace.quality_config.datasets["orders"].record_count.warning_min = 180
    isolated_workspace.quality_config.datasets["orders"].record_count.fail_min = 150
    isolated_workspace.quality_config.datasets["daily_revenue"].record_count.warning_min = 1
    isolated_workspace.quality_config.datasets["daily_revenue"].record_count.fail_min = 1

    generate_demo_data(
        isolated_workspace.storage.raw_dir,
        seed=42,
        days=12,
        num_customers=50,
        num_orders=200,
    )
    run_all_pipelines(config=isolated_workspace)
    gold_path = isolated_workspace.storage.gold_dir / "daily_revenue.parquet"
    silver_orders = isolated_workspace.storage.silver_dir / "orders.parquet"
    live_biz = extract_live_business_observations(gold_path, silver_orders)
    assert len(live_biz) >= 10
    assert all(obs.source_type == "LIVE" for obs in live_biz)
