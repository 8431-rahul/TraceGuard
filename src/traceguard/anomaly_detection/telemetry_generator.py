"""Deterministic 365-day historical telemetry generator with 3-way chronological splits."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import numpy as np
import pandas as pd

from traceguard.metadata.ml_repository import (
    AnomalyMetadataRepository,
    TelemetryObservationRecord,
)

DEFAULT_SIM_END = datetime(2026, 12, 11, 6, 0, 0, tzinfo=UTC)

OPERATIONAL_ANOMALY_SCENARIOS = (
    "volume_drop",
    "volume_spike",
    "latency_spike",
    "null_spike",
    "duplicate_burst",
    "output_drop",
)

BUSINESS_ANOMALY_SCENARIOS = (
    "revenue_drop",
    "revenue_spike",
    "order_volume_change",
    "aov_anomaly",
)


@dataclass(frozen=True)
class TelemetryGenerationSummary:
    """Summary of generated simulated historical observations and chronological splits."""

    days: int
    seed: int
    pipeline_observations: int
    business_observations: int
    total_observations: int
    operational_anomalies: int
    business_anomalies: int
    train_days: int
    calibration_days: int
    holdout_days: int
    start_date: str
    end_date: str


@dataclass(frozen=True)
class _PipelineProfile:
    base_records: int
    daily_amplitude: float
    weekend_drop: float
    base_duration_sec: float
    per_record_ms: float
    base_null_pct: float
    base_dup_pct: float


_PIPELINE_PROFILES: dict[str, _PipelineProfile] = {
    "customers_ingestion": _PipelineProfile(
        base_records=5000,
        daily_amplitude=0.05,
        weekend_drop=0.06,
        base_duration_sec=0.42,
        per_record_ms=0.05,
        base_null_pct=0.04,
        base_dup_pct=0.02,
    ),
    "orders_ingestion": _PipelineProfile(
        base_records=30000,
        daily_amplitude=0.10,
        weekend_drop=0.14,
        base_duration_sec=1.05,
        per_record_ms=0.042,
        base_null_pct=0.06,
        base_dup_pct=0.03,
    ),
    "daily_revenue_mart": _PipelineProfile(
        base_records=30,
        daily_amplitude=0.02,
        weekend_drop=0.0,
        base_duration_sec=0.58,
        per_record_ms=8.0,
        base_null_pct=0.0,
        base_dup_pct=0.0,
    ),
}


def split_chronological_three_way(
    df: pd.DataFrame,
    *,
    train_ratio: float = 0.60,
    calibration_ratio: float = 0.20,
    sort_col: str = "observation_timestamp",
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Split observations chronologically into non-overlapping train, cal, and holdout sets."""
    if df.empty:
        return df.copy(), df.copy(), df.copy()

    ordered = (
        df.sort_values(sort_col, kind="mergesort").reset_index(drop=True)
        if sort_col in df.columns
        else df.reset_index(drop=True)
    )
    n = len(ordered)
    train_end = max(int(n * train_ratio), 1)
    cal_end = max(train_end + int(n * calibration_ratio), train_end)
    cal_end = min(cal_end, n)

    train_df = ordered.iloc[:train_end].reset_index(drop=True)
    cal_df = ordered.iloc[train_end:cal_end].reset_index(drop=True)
    holdout_df = ordered.iloc[cal_end:].reset_index(drop=True)
    return train_df, cal_df, holdout_df


def _build_holdout_anomaly_schedule(
    days: int,
    train_ratio: float,
    calibration_ratio: float,
    scenarios: tuple[str, ...],
    rng: np.random.Generator,
) -> dict[int, str]:
    """Place realistic anomalies ONLY in the chronological holdout window.

    Training (0..60%) and calibration (60..80%) periods remain clean normal baselines.
    """
    holdout_start = int(days * (train_ratio + calibration_ratio))
    holdout_indices = list(range(holdout_start + 1, days - 1))
    if not holdout_indices:
        return {}

    desired = min(max(len(scenarios) + 5, 8), max(len(holdout_indices) // 4, 2))
    step = max(len(holdout_indices) // desired, 1)
    picked = holdout_indices[::step][:desired]

    shuffled = list(scenarios)
    rng.shuffle(shuffled)
    return {day_idx: shuffled[i % len(shuffled)] for i, day_idx in enumerate(picked)}


def generate_operational_telemetry(
    *,
    days: int = 365,
    seed: int = 42,
    train_ratio: float = 0.60,
    calibration_ratio: float = 0.20,
    end_time: datetime = DEFAULT_SIM_END,
) -> list[TelemetryObservationRecord]:
    """Generate deterministic simulated operational pipeline observations."""
    observations: list[TelemetryObservationRecord] = []
    start_time = end_time - timedelta(days=days - 1)

    for p_idx, (pipeline_name, profile) in enumerate(_PIPELINE_PROFILES.items()):
        rng = np.random.default_rng(seed + (p_idx + 1) * 101)
        schedule = _build_holdout_anomaly_schedule(
            days, train_ratio, calibration_ratio, OPERATIONAL_ANOMALY_SCENARIOS, rng
        )

        for day_idx in range(days):
            obs_ts = start_time + timedelta(days=day_idx, minutes=p_idx * 3)
            obs_date = obs_ts.date().isoformat()
            weekday = obs_ts.weekday()
            is_weekend = weekday >= 5

            # Realistic seasonality: weekly wave + weekend dip + gradual growth + benign jitter
            weekly_wave = 1.0 + profile.daily_amplitude * math.sin(2.0 * math.pi * weekday / 7.0)
            weekend_factor = 1.0 - (profile.weekend_drop if is_weekend else 0.0)
            growth_factor = 1.0 + (0.06 * (day_idx / max(days, 1)))
            noise_factor = float(rng.normal(1.0, 0.03))

            if pipeline_name == "daily_revenue_mart":
                records_read = max(28, int(round(profile.base_records + rng.normal(0.0, 0.8))))
            else:
                records_read = max(
                    10,
                    int(
                        round(
                            profile.base_records
                            * weekly_wave
                            * weekend_factor
                            * growth_factor
                            * noise_factor
                        )
                    ),
                )

            null_pct = max(0.0, round(profile.base_null_pct + float(rng.normal(0.0, 0.025)), 4))
            dup_pct = max(0.0, round(profile.base_dup_pct + float(rng.normal(0.0, 0.018)), 4))
            invalid_fraction = (null_pct + dup_pct) / 100.0
            invalid_records = max(0, int(round(records_read * invalid_fraction * 0.5)))
            records_written = max(0, records_read - invalid_records)

            # Occasional benign runtime jitter during normal operations (e.g. GC/disk pause)
            benign_jitter = 1.18 if float(rng.random()) < 0.04 else 1.0
            duration_sec = max(
                0.05,
                round(
                    (
                        profile.base_duration_sec
                        + (records_read * profile.per_record_ms / 1000.0)
                    )
                    * float(rng.normal(1.0, 0.055))
                    * benign_jitter,
                    4,
                ),
            )
            quality_failure_count = 0
            schema_change_indicator = 0

            scenario = schedule.get(day_idx, "normal")
            anomaly_label = 0

            if scenario != "normal":
                anomaly_label = 1
                if scenario == "volume_drop":
                    # Subtle-to-moderate 15%-28% volume reduction with normal latency
                    drop_factor = float(rng.uniform(0.72, 0.85))
                    records_read = max(1, int(round(records_read * drop_factor)))
                    records_written = max(0, records_read - invalid_records)
                elif scenario == "volume_spike":
                    spike_factor = float(rng.uniform(1.28, 1.55))
                    records_read = int(round(records_read * spike_factor))
                    records_written = max(0, records_read - invalid_records)
                    duration_sec = round(duration_sec * float(rng.uniform(1.18, 1.45)), 4)
                elif scenario == "latency_spike":
                    duration_sec = round(duration_sec * float(rng.uniform(2.1, 3.4)), 4)
                elif scenario == "null_spike":
                    # Moderate 2.2%-5.8% null bump (often subtle relative to 5% hard fail)
                    null_pct = round(float(rng.uniform(2.2, 5.8)), 4)
                    invalid_records = max(1, int(round(records_read * (null_pct / 100.0))))
                    records_written = max(0, records_read - invalid_records)
                    if null_pct > 5.0:
                        quality_failure_count = 1
                elif scenario == "duplicate_burst":
                    # Moderate 1.8%-4.8% duplicate bump
                    dup_pct = round(float(rng.uniform(1.8, 4.8)), 4)
                    invalid_records = max(1, int(round(records_read * (dup_pct / 100.0))))
                    records_written = max(0, records_read - invalid_records)
                    if dup_pct > 2.0:
                        quality_failure_count = 1
                elif scenario == "output_drop":
                    retention = float(rng.uniform(0.68, 0.84))
                    records_written = max(0, int(round(records_read * retention)))
                    invalid_records = max(0, records_read - records_written)
                    quality_failure_count = 1

            records_per_sec = round(records_read / max(duration_sec, 1e-4), 4)
            throughput = round(records_written / max(duration_sec, 1e-4), 4)
            ratio = records_written / records_read if records_read > 0 else 0.0
            output_input_ratio = round(ratio, 4)

            observations.append(
                TelemetryObservationRecord(
                    observation_id=f"sim-op-{pipeline_name}-d{day_idx:04d}",
                    observation_kind="PIPELINE",
                    pipeline_name=pipeline_name,
                    observation_timestamp=obs_ts.isoformat(),
                    observation_date=obs_date,
                    source_type="SIMULATED",
                    scenario_name=scenario,
                    anomaly_label=anomaly_label,
                    execution_duration_seconds=duration_sec,
                    records_read=records_read,
                    records_written=records_written,
                    invalid_records=invalid_records,
                    null_percentage=null_pct,
                    duplicate_percentage=dup_pct,
                    records_per_second=records_per_sec,
                    throughput=throughput,
                    output_input_ratio=output_input_ratio,
                    quality_failure_count=quality_failure_count,
                    schema_change_indicator=schema_change_indicator,
                    is_complete_day=1,
                    timezone_name="UTC",
                    execution_provenance="SIMULATED_TELEMETRY",
                    business_data_provenance="SYNTHETIC_DEMO",
                    metadata={"day_index": day_idx, "simulated": True},
                )
            )
    return observations


def generate_business_telemetry(
    *,
    days: int = 365,
    seed: int = 42,
    train_ratio: float = 0.60,
    calibration_ratio: float = 0.20,
    end_time: datetime = DEFAULT_SIM_END,
) -> list[TelemetryObservationRecord]:
    """Generate deterministic simulated daily e-commerce business metrics."""
    rng = np.random.default_rng(seed + 999)
    schedule = _build_holdout_anomaly_schedule(
        days, train_ratio, calibration_ratio, BUSINESS_ANOMALY_SCENARIOS, rng
    )

    observations: list[TelemetryObservationRecord] = []
    start_time = end_time - timedelta(days=days - 1)

    prev_revenue: float | None = None
    prev_orders: int | None = None

    for day_idx in range(days):
        obs_ts = start_time + timedelta(days=day_idx, minutes=10)
        obs_date = obs_ts.date().isoformat()
        weekday = obs_ts.weekday()
        is_weekend = weekday >= 5

        # Distinct weekday vs weekend customer purchasing pattern + mild annual trend
        weekday_mult = 0.86 if is_weekend else (1.06 if weekday in {2, 3, 4} else 1.0)
        annual_wave = 1.0 + 0.06 * math.sin(2.0 * math.pi * day_idx / 365.0)
        growth = 1.0 + (0.05 * (day_idx / max(days, 1)))

        total_orders = max(
            100,
            int(round(1000 * weekday_mult * annual_wave * growth * float(rng.normal(1.0, 0.035)))),
        )
        aov = max(35.0, round(86.0 * float(rng.normal(1.0, 0.03)), 2))
        total_revenue = round(total_orders * aov, 2)
        failed_orders = max(0, int(round(total_orders * float(rng.uniform(0.008, 0.017)))))

        scenario = schedule.get(day_idx, "normal")
        anomaly_label = 0
        if scenario != "normal":
            anomaly_label = 1
            if scenario == "revenue_drop":
                # Subtle-to-moderate revenue decline (22%-34%) via AOV/mix shift
                aov = round(aov * float(rng.uniform(0.66, 0.78)), 2)
                total_revenue = round(total_orders * aov, 2)
            elif scenario == "revenue_spike":
                aov = round(aov * float(rng.uniform(1.32, 1.55)), 2)
                total_revenue = round(total_orders * aov, 2)
            elif scenario == "order_volume_change":
                factor = float(rng.choice([0.65, 1.42]))
                total_orders = max(50, int(round(total_orders * factor)))
                total_revenue = round(total_orders * aov, 2)
                failed_orders = max(failed_orders, int(round(total_orders * 0.03)))
            elif scenario == "aov_anomaly":
                aov = round(aov * float(rng.choice([0.68, 1.38])), 2)
                total_revenue = round(total_orders * aov, 2)

        rev_change_pct = (
            round(((total_revenue - prev_revenue) / prev_revenue) * 100.0, 4)
            if prev_revenue and prev_revenue > 0
            else 0.0
        )
        vol_change_pct = (
            round(((total_orders - prev_orders) / prev_orders) * 100.0, 4)
            if prev_orders and prev_orders > 0
            else 0.0
        )
        prev_revenue = total_revenue
        prev_orders = total_orders

        observations.append(
            TelemetryObservationRecord(
                observation_id=f"sim-biz-daily_revenue_mart-d{day_idx:04d}",
                observation_kind="BUSINESS",
                pipeline_name="daily_revenue_mart",
                observation_timestamp=obs_ts.isoformat(),
                observation_date=obs_date,
                source_type="SIMULATED",
                scenario_name=scenario,
                anomaly_label=anomaly_label,
                total_orders=total_orders,
                total_revenue=total_revenue,
                average_order_value=aov,
                failed_orders=failed_orders,
                revenue_change_percentage=rev_change_pct,
                order_volume_change_percentage=vol_change_pct,
                is_complete_day=1,
                source_coverage_hours=24.0,
                timezone_name="UTC",
                execution_provenance="SIMULATED_TELEMETRY",
                business_data_provenance="SYNTHETIC_DEMO",
                metadata={"day_index": day_idx, "simulated": True},
            )
        )
    return observations


def generate_and_store_history(
    repository: AnomalyMetadataRepository,
    *,
    days: int = 365,
    seed: int = 42,
    train_ratio: float = 0.60,
    calibration_ratio: float = 0.20,
    replace_existing_simulated: bool = True,
) -> TelemetryGenerationSummary:
    """Generate simulated operational + business telemetry and persist safely to SQLite."""
    if replace_existing_simulated:
        repository.clear_simulated_telemetry()

    op_obs = generate_operational_telemetry(
        days=days,
        seed=seed,
        train_ratio=train_ratio,
        calibration_ratio=calibration_ratio,
    )
    biz_obs = generate_business_telemetry(
        days=days,
        seed=seed,
        train_ratio=train_ratio,
        calibration_ratio=calibration_ratio,
    )
    all_obs = op_obs + biz_obs
    repository.upsert_telemetry_observations(all_obs)

    dates = sorted({o.observation_date for o in all_obs})
    op_anomalies = sum(1 for o in op_obs if o.anomaly_label == 1)
    biz_anomalies = sum(1 for o in biz_obs if o.anomaly_label == 1)

    train_days = int(days * train_ratio)
    cal_days = int(days * calibration_ratio)
    holdout_days = max(0, days - train_days - cal_days)

    return TelemetryGenerationSummary(
        days=days,
        seed=seed,
        pipeline_observations=len(op_obs),
        business_observations=len(biz_obs),
        total_observations=len(all_obs),
        operational_anomalies=op_anomalies,
        business_anomalies=biz_anomalies,
        train_days=train_days,
        calibration_days=cal_days,
        holdout_days=holdout_days,
        start_date=dates[0] if dates else "",
        end_date=dates[-1] if dates else "",
    )


def build_live_pipeline_observation(
    run_row: dict[str, Any],
    *,
    quality_failures: int = 0,
    execution_provenance: str = "OBSERVED_LOCAL_EXECUTION",
    business_data_provenance: str = "SYNTHETIC_DEMO",
) -> TelemetryObservationRecord:
    """Convert a Phase 1 ``pipeline_runs`` row into a LIVE telemetry observation."""
    if (
        execution_provenance == "OBSERVED_LOCAL_EXECUTION"
        and business_data_provenance == "PRODUCTION_DATA"
    ):
        raise ValueError(
            "Local demo/synthetic executions cannot automatically label data as PRODUCTION_DATA."
        )
    records_read = int(run_row.get("records_read") or 0)
    records_written = int(run_row.get("records_written") or 0)
    invalid_records = int(run_row.get("number_of_invalid_records") or 0)
    duration = float(run_row.get("execution_duration") or 0.0)
    safe_duration = max(duration, 1e-4)

    null_pct = float(run_row.get("null_percentage") or 0.0)
    dup_pct = float(run_row.get("duplicate_percentage") or 0.0)
    records_per_sec = round(records_read / safe_duration, 4) if records_read > 0 else 0.0
    throughput = round(records_written / safe_duration, 4) if records_written > 0 else 0.0
    output_input_ratio = round(records_written / records_read, 4) if records_read > 0 else 0.0

    err_msg = (run_row.get("error_message") or "").lower()
    schema_ind = 1 if ("schema" in err_msg or "data_types" in err_msg) else 0
    ts = str(run_row.get("start_timestamp") or datetime.now(UTC).isoformat())

    return TelemetryObservationRecord(
        observation_id=f"live-op-{run_row['run_id']}",
        observation_kind="PIPELINE",
        pipeline_name=str(run_row["pipeline_name"]),
        observation_timestamp=ts,
        observation_date=ts[:10],
        source_type="LIVE",
        scenario_name=str(run_row.get("injected_fault") or "live_execution"),
        anomaly_label=None,
        source_run_id=str(run_row["run_id"]),
        execution_duration_seconds=round(duration, 4),
        records_read=records_read,
        records_written=records_written,
        invalid_records=invalid_records,
        null_percentage=null_pct,
        duplicate_percentage=dup_pct,
        records_per_second=records_per_sec,
        throughput=throughput,
        output_input_ratio=output_input_ratio,
        quality_failure_count=quality_failures,
        schema_change_indicator=schema_ind,
        is_complete_day=1,
        timezone_name="UTC",
        execution_provenance=execution_provenance,
        business_data_provenance=business_data_provenance,
        metadata={"execution_status": run_row.get("execution_status"), "live": True},
    )
