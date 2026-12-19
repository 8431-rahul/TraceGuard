"""Rolling weekday-aware robust statistical anomaly detection for operational telemetry."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd

from traceguard.config.models import StatisticalDetectorSettings

_METRIC_TO_ANOMALY_TYPE: dict[str, str] = {
    "execution_duration_seconds": "LATENCY_SPIKE",
    "records_read": "VOLUME_ANOMALY",
    "records_written": "OUTPUT_ANOMALY",
    "null_percentage": "NULL_SPIKE",
    "duplicate_percentage": "DUPLICATE_BURST",
    "records_per_second": "THROUGHPUT_ANOMALY",
    "output_input_ratio": "OUTPUT_DROP",
}

_LOW_RATE_METRICS: frozenset[str] = frozenset({"null_percentage", "duplicate_percentage"})


@dataclass(frozen=True)
class StatisticalDetectionResult:
    """Detection outcome and baseline comparison for a single observation."""

    observation_id: str
    pipeline_name: str
    anomaly_score: float
    threshold: float
    is_anomaly: bool
    anomaly_type: str
    consecutive_count: int
    is_persistent: bool
    top_signals: list[dict[str, Any]]
    observed_metrics: dict[str, float]
    baseline_metrics: dict[str, float]


def compute_robust_z(
    observed: float,
    history: np.ndarray,
    *,
    metric_name: str,
    zero_mad_std_floor: float,
    relative_tolerance_pct: float,
) -> tuple[float, dict[str, float]]:
    """Compute robust Z-score against a historical array, handling zero variance safely."""
    med = float(np.median(history))
    mean = float(np.mean(history))
    std = float(np.std(history, ddof=1)) if len(history) > 1 else 0.0
    mad = float(np.median(np.abs(history - med)))
    scaled_mad = 1.4826 * mad

    diff = observed - med
    if metric_name.endswith("_change_percentage"):
        # Percentage-change metrics center near 0%; use additive percentage-point floor.
        if abs(diff) < relative_tolerance_pct:
            return 0.0, {
                "median": round(med, 4),
                "mean": round(mean, 4),
                "std": round(std, 4),
                "mad": round(mad, 4),
            }
        scale = max(scaled_mad, std, relative_tolerance_pct)
    else:
        if abs(med) > 1e-6 and (abs(diff) / abs(med)) * 100.0 < relative_tolerance_pct:
            return 0.0, {
                "median": round(med, 4),
                "mean": round(mean, 4),
                "std": round(std, 4),
                "mad": round(mad, 4),
            }

        if scaled_mad >= zero_mad_std_floor:
            scale = scaled_mad
        elif std >= zero_mad_std_floor:
            scale = std
        elif metric_name in _LOW_RATE_METRICS:
            scale = 0.25
        else:
            scale = max(abs(med) * (relative_tolerance_pct / 100.0), 0.05)

    robust_z = abs(diff) / max(scale, zero_mad_std_floor)
    return float(robust_z), {
        "median": round(med, 4),
        "mean": round(mean, 4),
        "std": round(std, 4),
        "mad": round(mad, 4),
    }


def _infer_anomaly_type(top_signal: dict[str, Any] | None) -> str:
    if not top_signal:
        return "OPERATIONAL_ANOMALY"
    metric = str(top_signal["metric"])
    observed = float(top_signal["observed"])
    baseline = float(top_signal["baseline_median"])
    if metric == "records_read":
        return "VOLUME_DROP" if observed < baseline else "VOLUME_SPIKE"
    if metric == "records_written":
        return "OUTPUT_DROP" if observed < baseline else "VOLUME_SPIKE"
    return _METRIC_TO_ANOMALY_TYPE.get(metric, "OPERATIONAL_ANOMALY")


class StatisticalDetector:
    """Rolling median/MAD robust Z-score detector using strictly past observations."""

    detector_name = "statistical_robust_z"
    version = "stat-v2.1"

    def __init__(self, settings: StatisticalDetectorSettings) -> None:
        self.settings = settings

    def score_dataframe(
        self,
        observations_df: pd.DataFrame,
        *,
        pipeline_name: str,
        target_indices: list[int] | None = None,
    ) -> list[StatisticalDetectionResult]:
        """Score observations chronologically using only prior points in the window."""
        if observations_df.empty:
            return []

        df = observations_df.sort_values("observation_timestamp", kind="mergesort").reset_index(
            drop=True
        )
        ts_series = pd.to_datetime(df["observation_timestamp"], errors="coerce", utc=True)
        is_weekend_series = ts_series.dt.day_of_week >= 5

        metrics = [m for m in self.settings.monitored_metrics if m in df.columns]
        indices_to_score = (
            set(target_indices) if target_indices is not None else set(range(len(df)))
        )

        results: list[StatisticalDetectionResult] = []
        consecutive_streak = 0

        for idx in range(len(df)):
            row = df.iloc[idx]
            obs_id = str(row["observation_id"])
            win_start = max(0, idx - self.settings.window_size)
            prior_df = df.iloc[win_start:idx]
            prior_weekend = is_weekend_series.iloc[win_start:idx]
            has_ts = pd.notna(ts_series.iloc[idx])
            curr_weekend = bool(is_weekend_series.iloc[idx]) if has_ts else False

            observed_metrics: dict[str, float] = {}
            baseline_metrics: dict[str, float] = {}
            signals: list[dict[str, Any]] = []

            for metric in metrics:
                val = pd.to_numeric(row[metric], errors="coerce")
                if pd.isna(val):
                    continue
                val_f = float(val)
                observed_metrics[metric] = round(val_f, 4)

                prior_series = pd.to_numeric(prior_df[metric], errors="coerce")
                valid_mask = prior_series.notna()
                if int(valid_mask.sum()) < self.settings.min_observations:
                    continue

                if self.settings.weekday_aware:
                    group_mask = valid_mask & (prior_weekend == curr_weekend)
                    if int(group_mask.sum()) >= self.settings.min_weekday_observations:
                        prior_vals = prior_series.loc[group_mask].to_numpy()
                        comparison_scope = "weekend" if curr_weekend else "weekday"
                    else:
                        prior_vals = prior_series.loc[valid_mask].to_numpy()
                        comparison_scope = "all_days"
                else:
                    prior_vals = prior_series.loc[valid_mask].to_numpy()
                    comparison_scope = "all_days"

                z_score, stats = compute_robust_z(
                    val_f,
                    prior_vals,
                    metric_name=metric,
                    zero_mad_std_floor=self.settings.zero_mad_std_floor,
                    relative_tolerance_pct=self.settings.relative_tolerance_pct,
                )
                baseline_metrics[metric] = stats["median"]
                pct_diff = (
                    ((val_f - stats["median"]) / abs(stats["median"])) * 100.0
                    if abs(stats["median"]) > 1e-6
                    else (val_f * 100.0 if val_f != 0 else 0.0)
                )
                signals.append(
                    {
                        "metric": metric,
                        "observed": round(val_f, 4),
                        "baseline_median": stats["median"],
                        "baseline_mean": stats["mean"],
                        "baseline_std": stats["std"],
                        "baseline_mad": stats["mad"],
                        "robust_z": round(z_score, 4),
                        "pct_diff": round(pct_diff, 2),
                        "comparison_scope": comparison_scope,
                    }
                )

            signals.sort(key=lambda s: s["robust_z"], reverse=True)
            top_signals = signals[:3]
            max_z = top_signals[0]["robust_z"] if top_signals else 0.0
            is_anomaly = max_z >= self.settings.robust_z_threshold
            consecutive_streak = consecutive_streak + 1 if is_anomaly else 0

            if idx not in indices_to_score:
                continue

            anomaly_type = (
                _infer_anomaly_type(top_signals[0]) if is_anomaly else "NORMAL"
            )
            results.append(
                StatisticalDetectionResult(
                    observation_id=obs_id,
                    pipeline_name=pipeline_name,
                    anomaly_score=round(float(max_z), 4),
                    threshold=self.settings.robust_z_threshold,
                    is_anomaly=is_anomaly,
                    anomaly_type=anomaly_type,
                    consecutive_count=consecutive_streak,
                    is_persistent=consecutive_streak >= self.settings.consecutive_anomaly_window,
                    top_signals=top_signals,
                    observed_metrics=observed_metrics,
                    baseline_metrics=baseline_metrics,
                )
            )
        return results
