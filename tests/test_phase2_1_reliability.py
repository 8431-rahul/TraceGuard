"""Comprehensive Phase 2.1 tests for source isolation, calibration, and completeness."""

from __future__ import annotations

from datetime import UTC, datetime

import pandas as pd
import pytest

from traceguard.anomaly_detection.business_metrics import (
    BusinessMetricsDetector,
    extract_live_business_observations,
)
from traceguard.anomaly_detection.evaluation import AnomalyEvaluationService
from traceguard.anomaly_detection.isolation_forest import (
    IsolationForestEngine,
    SourceMismatchError,
)
from traceguard.anomaly_detection.scoring import AnomalyScoringService
from traceguard.anomaly_detection.statistical import StatisticalDetector
from traceguard.anomaly_detection.telemetry_generator import (
    generate_and_store_history,
    generate_operational_telemetry,
    split_chronological_three_way,
)
from traceguard.config.loader import TraceGuardConfig
from traceguard.metadata.ml_repository import (
    AnomalyMetadataRepository,
    TelemetryObservationRecord,
)
from traceguard.metadata.repository import MetadataRepository, PipelineRunRecord
from traceguard.storage.parquet_io import compute_daily_revenue_mart_duckdb, write_parquet


def _make_pipeline_obs(
    obs_id: str,
    ts: str,
    source_type: str,
    *,
    pipeline_name: str = "orders_ingestion",
    records_read: int = 30000,
    duration: float = 0.40,
) -> TelemetryObservationRecord:
    return TelemetryObservationRecord(
        observation_id=obs_id,
        observation_kind="PIPELINE",
        pipeline_name=pipeline_name,
        observation_timestamp=ts,
        observation_date=ts[:10],
        source_type=source_type,
        scenario_name="normal",
        anomaly_label=0 if source_type == "SIMULATED" else None,
        execution_duration_seconds=duration,
        records_read=records_read,
        records_written=records_read,
        invalid_records=0,
        null_percentage=0.0,
        duplicate_percentage=0.0,
        records_per_second=round(records_read / max(duration, 1e-4), 4),
        throughput=round(records_read / max(duration, 1e-4), 4),
        output_input_ratio=1.0,
        quality_failure_count=0,
        schema_change_indicator=0,
    )


def test_source_specific_model_training_and_refusals(
    isolated_workspace: TraceGuardConfig,
) -> None:
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)
    engine = IsolationForestEngine(
        isolated_workspace.anomaly_config,
        isolated_workspace.storage.models_dir,
    )

    # 1. Train SIMULATED model
    generate_and_store_history(ml_repo, days=365, seed=42, train_ratio=0.60, calibration_ratio=0.20)
    sim_rows = ml_repo.list_telemetry_observations(
        observation_kind="PIPELINE",
        pipeline_name="orders_ingestion",
        source_type="SIMULATED",
        ascending=True,
    )
    sim_outcome = engine.train_pipeline_model(
        "orders_ingestion", pd.DataFrame(sim_rows), ml_repo, training_source_type="SIMULATED"
    )
    assert sim_outcome.status == "TRAINED"
    assert sim_outcome.model_record.training_source_type == "SIMULATED"

    # 2. Train separate LIVE model on 160 normal LIVE runs (96 train, 32 cal >= 30)
    live_obs = [
        _make_pipeline_obs(
            f"live-train-{i:03d}",
            f"2026-09-{(i % 28) + 1:02d}T{(i // 28):02d}:00:00+00:00",
            "LIVE",
            records_read=30000 + (i % 5) * 100,
            duration=0.35 + (i % 3) * 0.01,
        )
        for i in range(160)
    ]
    ml_repo.upsert_telemetry_observations(live_obs)
    live_rows = ml_repo.list_telemetry_observations(
        observation_kind="PIPELINE",
        pipeline_name="orders_ingestion",
        source_type="LIVE",
        ascending=True,
    )
    live_outcome = engine.train_pipeline_model(
        "orders_ingestion", pd.DataFrame(live_rows), ml_repo, training_source_type="LIVE"
    )
    assert live_outcome.status == "TRAINED"
    assert live_outcome.model_record.training_source_type == "LIVE"

    # Both active models coexist independently without overwriting each other
    assert ml_repo.get_active_model("orders_ingestion", source_type="SIMULATED") is not None
    assert ml_repo.get_active_model("orders_ingestion", source_type="LIVE") is not None

    # 3. Simulated model must refuse to score LIVE observations
    sim_bundle = engine.load_bundle("orders_ingestion", ml_repo, source_type="SIMULATED")
    with pytest.raises(SourceMismatchError):
        engine.score_observations(
            "orders_ingestion",
            pd.DataFrame(live_rows),
            ml_repo,
            source_type="LIVE",
            bundle_override=sim_bundle,
        )

    # 4. Live model must refuse to score SIMULATED observations
    live_bundle = engine.load_bundle("orders_ingestion", ml_repo, source_type="LIVE")
    with pytest.raises(SourceMismatchError):
        engine.score_observations(
            "orders_ingestion",
            pd.DataFrame(sim_rows),
            ml_repo,
            source_type="SIMULATED",
            bundle_override=live_bundle,
        )


def test_insufficient_live_baseline_never_uses_simulated_or_creates_false_incidents(
    isolated_workspace: TraceGuardConfig,
) -> None:
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)
    meta_repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    meta_repo.upsert_pipeline_definitions(isolated_workspace.pipelines_config.pipelines)

    # Train simulated models (1.05s baseline)
    generate_and_store_history(ml_repo, days=365, seed=42, train_ratio=0.60, calibration_ratio=0.20)
    engine = IsolationForestEngine(
        isolated_workspace.anomaly_config,
        isolated_workspace.storage.models_dir,
    )
    for pname in isolated_workspace.pipelines_config.pipelines:
        rows = ml_repo.list_telemetry_observations(
            observation_kind="PIPELINE",
            pipeline_name=pname,
            source_type="SIMULATED",
            ascending=True,
        )
        engine.train_pipeline_model(
            pname, pd.DataFrame(rows), ml_repo, training_source_type="SIMULATED"
        )

    # Insert only 2 fast LIVE runs (0.36s duration vs 1.05s simulated) -> below minimum 30
    for i in range(2):
        meta_repo.create_pipeline_run(
            PipelineRunRecord(
                run_id=f"run-fast-{i}",
                pipeline_name="orders_ingestion",
                execution_status="SUCCESS",
                start_timestamp=f"2026-12-10T0{i}:00:00+00:00",
                end_timestamp=f"2026-12-10T0{i}:00:00+00:00",
                execution_duration=0.36,
                records_read=30000,
                records_written=30000,
            )
        )

    scorer = AnomalyScoringService(isolated_workspace)
    batch = scorer.detect_with_status(source="live")

    assert all(r.status == "INSUFFICIENT_LIVE_BASELINE" for r in batch.readiness)
    assert batch.anomalies == []
    assert any(s.detector_status == "INSUFFICIENT_LIVE_BASELINE" for s in batch.scores)
    assert meta_repo.list_incidents() == []


def test_chronological_three_way_split_and_calibration_safeguards(
    isolated_workspace: TraceGuardConfig,
) -> None:
    obs = generate_operational_telemetry(
        days=365, seed=42, train_ratio=0.60, calibration_ratio=0.20
    )
    orders_df = pd.DataFrame([o.model_dump() for o in obs if o.pipeline_name == "orders_ingestion"])
    train_df, cal_df, holdout_df = split_chronological_three_way(
        orders_df, train_ratio=0.60, calibration_ratio=0.20
    )

    # Non-overlapping chronological windows
    assert train_df["observation_timestamp"].max() < cal_df["observation_timestamp"].min()
    assert cal_df["observation_timestamp"].max() < holdout_df["observation_timestamp"].min()
    # Train and calibration periods contain normal baseline observations only
    assert int((train_df["anomaly_label"] == 1).sum()) == 0
    assert int((cal_df["anomaly_label"] == 1).sum()) == 0
    assert int((holdout_df["anomaly_label"] == 1).sum()) > 0

    # Calibration safeguard rejects < min_calibration_observations (30)
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)
    engine = IsolationForestEngine(
        isolated_workspace.anomaly_config,
        isolated_workspace.storage.models_dir,
    )
    too_few_cal = orders_df.iloc[:120].copy()  # 20% of 120 = 24 < 30
    outcome = engine.train_pipeline_model("orders_ingestion", too_few_cal, ml_repo)
    assert outcome.status == "INSUFFICIENT_DATA"


def test_partial_day_exclusion_complete_day_acceptance_and_utc_timezone_boundaries(
    isolated_workspace: TraceGuardConfig,
) -> None:
    customers_silver = isolated_workspace.storage.silver_dir / "customers.parquet"
    orders_silver = isolated_workspace.storage.silver_dir / "orders.parquet"
    gold_path = isolated_workspace.storage.gold_dir / "daily_revenue.parquet"

    write_parquet(pd.DataFrame({"customer_id": ["CUST-1"]}), customers_silver)

    # Build 16 complete UTC days (00:10Z..23:40Z) + 1 boundary partial day (01:00Z..02:00Z)
    order_rows = []
    oid = 1
    for day in range(1, 17):
        for hr in (0, 6, 12, 18, 23):
            order_rows.append(
                {
                    "order_id": f"ORD-{oid:05d}",
                    "customer_id": "CUST-1",
                    "transaction_amount": 100.0,
                    "order_status": "COMPLETED",
                    "order_timestamp": pd.Timestamp(f"2026-11-{day:02d}T{hr:02d}:30:00Z"),
                }
            )
            oid += 1

    # Late-UTC orders at 22:45Z on 2026-11-16 (would shift to Nov 17 if local TZ used)
    order_rows.append(
        {
            "order_id": f"ORD-{oid:05d}",
            "customer_id": "CUST-1",
            "transaction_amount": 100.0,
            "order_status": "COMPLETED",
            "order_timestamp": pd.Timestamp("2026-11-16T22:45:00Z"),
        }
    )
    oid += 1

    # Add partial in-progress UTC day 2026-11-17 (only 01:00Z and 02:30Z -> 1.5h coverage)
    for hr in (1, 2):
        order_rows.append(
            {
                "order_id": f"ORD-{oid:05d}",
                "customer_id": "CUST-1",
                "transaction_amount": 100.0,
                "order_status": "COMPLETED",
                "order_timestamp": pd.Timestamp(f"2026-11-17T{hr:02d}:00:00Z"),
            }
        )
        oid += 1

    write_parquet(pd.DataFrame(order_rows), orders_silver)
    gold_df = compute_daily_revenue_mart_duckdb(customers_silver, orders_silver)
    write_parquet(gold_df, gold_path)

    # Verify UTC timezone boundaries: Nov 16 includes 22:45Z (count = 6); Nov 17 has 2
    gold_dates = {
        str(r["order_date"])[:10]: int(r["transaction_count"])
        for _, r in gold_df.iterrows()
    }
    assert gold_dates["2026-11-16"] == 6
    assert gold_dates["2026-11-17"] == 2

    biz_obs = extract_live_business_observations(
        gold_path,
        orders_silver,
        min_coverage_hours=18.0,
        min_max_hour_utc=21,
        reference_now_utc=datetime(2026, 11, 17, 4, 0, tzinfo=UTC),
    )
    by_date = {o.observation_date: o for o in biz_obs}

    # Complete days accepted, partial current day preserved with is_complete_day=0
    assert by_date["2026-11-16"].is_complete_day == 1
    assert by_date["2026-11-17"].is_complete_day == 0
    assert by_date["2026-11-17"].completeness_reason is not None

    # Business detector excludes partial day from anomaly scoring (no false order-volume alert!)
    detector = BusinessMetricsDetector(
        isolated_workspace.anomaly_config.business_metrics_detector
    )
    biz_results = detector.score_dataframe(pd.DataFrame([o.model_dump() for o in biz_obs]))
    partial_res = next(r for r in biz_results if r.observation_date == "2026-11-17")
    assert partial_res.is_complete_day is False
    assert partial_res.is_anomaly is False
    assert partial_res.anomaly_type == "INCOMPLETE_DAY_EXCLUDED"


def test_weekday_aware_statistical_comparison_avoids_weekend_false_positive(
    isolated_workspace: TraceGuardConfig,
) -> None:
    detector = StatisticalDetector(isolated_workspace.anomaly_config.statistical_detector)
    rows = []
    # 28 days starting Monday 2026-11-02: weekdays ~30,000, weekends ~22,000 (27% natural drop)
    for day in range(29):
        dt = pd.Timestamp("2026-11-02T06:00:00Z") + pd.Timedelta(days=day)
        is_wknd = dt.day_of_week >= 5
        vol = 22000 if is_wknd else 30000
        rows.append(
            {
                "observation_id": f"wk-{day}",
                "observation_timestamp": dt.isoformat(),
                "execution_duration_seconds": 0.8 if is_wknd else 1.0,
                "records_read": vol,
                "records_written": vol,
                "null_percentage": 0.05,
                "duplicate_percentage": 0.02,
                "records_per_second": round(vol / (0.8 if is_wknd else 1.0), 2),
                "output_input_ratio": 1.0,
            }
        )

    results = detector.score_dataframe(pd.DataFrame(rows), pipeline_name="orders_ingestion")
    # Day 28 (Monday) and Day 27 (Sunday) should NOT trigger false positives after warm-up
    assert not results[-1].is_anomaly
    assert not results[-2].is_anomaly


def test_simulated_never_creates_live_incidents_and_eval_is_reproducible(
    isolated_workspace: TraceGuardConfig,
) -> None:
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)
    meta_repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    meta_repo.upsert_pipeline_definitions(isolated_workspace.pipelines_config.pipelines)

    generate_and_store_history(ml_repo, days=365, seed=42, train_ratio=0.60, calibration_ratio=0.20)
    engine = IsolationForestEngine(
        isolated_workspace.anomaly_config,
        isolated_workspace.storage.models_dir,
    )
    for pname in isolated_workspace.pipelines_config.pipelines:
        rows = ml_repo.list_telemetry_observations(
            observation_kind="PIPELINE",
            pipeline_name=pname,
            source_type="SIMULATED",
            ascending=True,
        )
        engine.train_pipeline_model(
            pname, pd.DataFrame(rows), ml_repo, training_source_type="SIMULATED"
        )

    scorer = AnomalyScoringService(isolated_workspace)
    sim_batch = scorer.detect_with_status(source="simulated")
    assert len(sim_batch.anomalies) > 0
    # Simulated anomalies must NEVER create LIVE incidents in incidents table
    assert meta_repo.list_incidents() == []

    # Reproducibility check for evaluation
    eval_svc = AnomalyEvaluationService(isolated_workspace)
    eval_a = eval_svc.evaluate_all()
    eval_b = eval_svc.evaluate_all()
    metrics_a = [
        (
            e.pipeline_name,
            e.detector_name,
            e.true_positives,
            e.false_positives,
            e.f1_score,
            e.false_positive_rate,
        )
        for e in eval_a
    ]
    metrics_b = [
        (
            e.pipeline_name,
            e.detector_name,
            e.true_positives,
            e.false_positives,
            e.f1_score,
            e.false_positive_rate,
        )
        for e in eval_b
    ]
    assert metrics_a == metrics_b
