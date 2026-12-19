"""Leak-free numerical feature engineering for pipeline telemetry observations."""

from __future__ import annotations

import numpy as np
import pandas as pd

DEFAULT_OPERATIONAL_FEATURES: tuple[str, ...] = (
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
)

FORBIDDEN_LABEL_COLUMNS: frozenset[str] = frozenset(
    {
        "anomaly_label",
        "scenario_name",
        "source_type",
        "observation_id",
        "observation_timestamp",
        "observation_date",
        "source_run_id",
    }
)


def _safe_numeric_series(df: pd.DataFrame, column: str, default: float = 0.0) -> pd.Series:
    if column not in df.columns:
        return pd.Series(default, index=df.index, dtype=float)
    series = pd.to_numeric(df[column], errors="coerce").astype(float)
    series = series.replace([np.inf, -np.inf], np.nan).fillna(default)
    return series


def _past_only_change_pct(series: pd.Series, window: int) -> pd.Series:
    """Compute percent change against a strict past-only rolling median (no future leakage)."""
    past_median = series.shift(1).rolling(window=window, min_periods=1).median()
    pct_change = pd.Series(0.0, index=series.index, dtype=float)
    valid = past_median.notna() & (past_median.abs() > 1e-9)
    delta = series.loc[valid] - past_median.loc[valid]
    pct_change.loc[valid] = (delta / past_median.loc[valid]) * 100.0
    pct_change = pct_change.replace([np.inf, -np.inf], 0.0).fillna(0.0)
    return pct_change.clip(lower=-500.0, upper=1000.0)


def validate_feature_list(feature_names: list[str] | tuple[str, ...]) -> list[str]:
    """Ensure requested ML features never include ground-truth labels or metadata IDs."""
    validated = list(feature_names)
    forbidden = set(validated) & FORBIDDEN_LABEL_COLUMNS
    if forbidden:
        raise ValueError(
            f"Forbidden label/identifier columns cannot be used as ML features: {sorted(forbidden)}"
        )
    return validated


def engineer_operational_features(
    observations_df: pd.DataFrame,
    *,
    feature_names: list[str] | tuple[str, ...] | None = None,
    baseline_window: int = 14,
) -> pd.DataFrame:
    """Transform chronological pipeline telemetry into clean, finite ML features.

    Assumes rows for a single pipeline or sorts chronologically by
    ``observation_timestamp`` before computing past-only rolling changes.
    """
    selected = validate_feature_list(feature_names or DEFAULT_OPERATIONAL_FEATURES)
    if observations_df.empty:
        return pd.DataFrame(columns=selected, dtype=float)

    df = observations_df.copy()
    if "observation_timestamp" in df.columns:
        df = df.sort_values("observation_timestamp", kind="mergesort")

    records_read = _safe_numeric_series(df, "records_read", 0.0).clip(lower=0.0)
    records_written = _safe_numeric_series(df, "records_written", 0.0).clip(lower=0.0)
    duration = _safe_numeric_series(df, "execution_duration_seconds", 0.0).clip(lower=0.0)
    invalid_records = _safe_numeric_series(df, "invalid_records", 0.0).clip(lower=0.0)
    null_pct = _safe_numeric_series(df, "null_percentage", 0.0).clip(lower=0.0, upper=100.0)
    dup_pct = _safe_numeric_series(df, "duplicate_percentage", 0.0).clip(lower=0.0, upper=100.0)
    q_failures = _safe_numeric_series(df, "quality_failure_count", 0.0).clip(lower=0.0)
    schema_ind = _safe_numeric_series(df, "schema_change_indicator", 0.0).clip(lower=0.0, upper=1.0)

    safe_duration = duration.where(duration > 1e-4, 1e-4)
    records_per_sec = np.where(records_read > 0, records_read / safe_duration, 0.0)
    output_input_ratio = np.where(records_read > 0, records_written / records_read, 0.0)

    engineered = pd.DataFrame(index=df.index)
    engineered["log_records_read"] = np.log1p(records_read)
    engineered["log_records_written"] = np.log1p(records_written)
    engineered["log_execution_duration"] = np.log1p(duration)
    engineered["log_invalid_records"] = np.log1p(invalid_records)
    engineered["null_percentage"] = null_pct
    engineered["duplicate_percentage"] = dup_pct
    engineered["records_per_second"] = pd.Series(records_per_sec, index=df.index, dtype=float)
    ratio_series = pd.Series(output_input_ratio, index=df.index, dtype=float)
    engineered["output_input_ratio"] = ratio_series.clip(lower=0.0, upper=2.0)
    engineered["quality_failure_count"] = q_failures
    engineered["records_read_change_percentage"] = _past_only_change_pct(
        records_read, window=max(baseline_window, 2)
    )
    engineered["execution_duration_change_percentage"] = _past_only_change_pct(
        duration, window=max(baseline_window, 2)
    )
    engineered["schema_change_indicator"] = schema_ind

    for col in selected:
        if col not in engineered.columns:
            engineered[col] = _safe_numeric_series(df, col, 0.0)

    result = engineered[selected].replace([np.inf, -np.inf], 0.0).fillna(0.0).astype(float)
    # Restore original caller row order while keeping chronological computation intact
    return result.loc[observations_df.index]
