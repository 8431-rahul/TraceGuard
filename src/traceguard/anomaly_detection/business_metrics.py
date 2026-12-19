"""Business metric anomaly detection with UTC complete-day validation."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd

from traceguard.anomaly_detection.statistical import compute_robust_z
from traceguard.config.models import BusinessMetricsDetectorSettings
from traceguard.metadata.ml_repository import TelemetryObservationRecord
from traceguard.storage.parquet_io import query_parquet_duckdb

_BIZ_METRIC_TO_TYPE: dict[str, str] = {
    "total_revenue": "REVENUE_ANOMALY",
    "revenue_change_percentage": "REVENUE_ANOMALY",
    "total_orders": "ORDER_VOLUME_ANOMALY",
    "order_volume_change_percentage": "ORDER_VOLUME_ANOMALY",
    "average_order_value": "AOV_ANOMALY",
    "failed_orders": "FAILED_ORDERS_ANOMALY",
}


@dataclass(frozen=True)
class BusinessMetricDetectionResult:
    """Detection outcome for a single daily business observation."""

    observation_id: str
    observation_date: str
    anomaly_score: float
    threshold: float
    is_anomaly: bool
    anomaly_type: str
    is_complete_day: bool
    completeness_reason: str | None
    observed_value: float | None
    expected_value: float | None
    percentage_deviation: float | None
    top_signals: list[dict[str, Any]]
    observed_metrics: dict[str, float]
    baseline_metrics: dict[str, float]
    explanation: str


def extract_live_business_observations(
    gold_path: Path,
    silver_orders_path: Path | None = None,
    *,
    min_coverage_hours: float = 18.0,
    min_max_hour_utc: int = 21,
    reference_now_utc: datetime | None = None,
    execution_provenance: str = "OBSERVED_LOCAL_EXECUTION",
    business_data_provenance: str = "SYNTHETIC_DEMO",
) -> list[TelemetryObservationRecord]:
    """Query Gold daily revenue and Silver UTC watermarks, marking partial days."""
    if (
        execution_provenance == "OBSERVED_LOCAL_EXECUTION"
        and business_data_provenance == "PRODUCTION_DATA"
    ):
        raise ValueError(
            "Local demo/synthetic Gold datasets cannot be auto-labelled as PRODUCTION_DATA."
        )
    if not gold_path.is_file():
        return []

    if silver_orders_path is not None and silver_orders_path.is_file():
        sql = """
            WITH daily_silver AS (
                SELECT
                    CAST((order_timestamp AT TIME ZONE 'UTC') AS DATE) AS order_date,
                    COUNT(*) FILTER (WHERE order_status IN ('FAILED', 'REFUNDED')) AS failed_orders,
                    MIN(order_timestamp AT TIME ZONE 'UTC') AS first_event_utc,
                    MAX(order_timestamp AT TIME ZONE 'UTC') AS last_event_utc,
                    EXTRACT(
                        EPOCH FROM (
                            MAX(order_timestamp AT TIME ZONE 'UTC')
                            - MIN(order_timestamp AT TIME ZONE 'UTC')
                        )
                    ) / 3600.0 AS coverage_hours,
                    EXTRACT(HOUR FROM MIN(order_timestamp AT TIME ZONE 'UTC')) AS first_hour_utc,
                    EXTRACT(HOUR FROM MAX(order_timestamp AT TIME ZONE 'UTC')) AS last_hour_utc
                FROM read_parquet(?)
                GROUP BY CAST((order_timestamp AT TIME ZONE 'UTC') AS DATE)
            )
            SELECT
                g.order_date,
                g.transaction_count AS total_orders,
                g.daily_revenue AS total_revenue,
                g.average_order_value,
                COALESCE(s.failed_orders, 0) AS failed_orders,
                s.first_event_utc,
                s.last_event_utc,
                s.coverage_hours,
                s.first_hour_utc,
                s.last_hour_utc
            FROM read_parquet(?) AS g
            LEFT JOIN daily_silver AS s ON g.order_date = s.order_date
            ORDER BY g.order_date ASC
        """
        df = query_parquet_duckdb(sql, params=[str(silver_orders_path), str(gold_path)])
    else:
        sql = """
            SELECT
                order_date,
                transaction_count AS total_orders,
                daily_revenue AS total_revenue,
                average_order_value,
                0 AS failed_orders,
                NULL AS first_event_utc,
                NULL AS last_event_utc,
                NULL AS coverage_hours,
                NULL AS first_hour_utc,
                NULL AS last_hour_utc
            FROM read_parquet(?)
            ORDER BY order_date ASC
        """
        df = query_parquet_duckdb(sql, params=[str(gold_path)])

    if df.empty:
        return []

    df["obs_date_str"] = df["order_date"].astype(str).str.slice(0, 10)
    min_date_str = str(df["obs_date_str"].iloc[0])
    max_date_str = str(df["obs_date_str"].iloc[-1])

    records: list[TelemetryObservationRecord] = []
    prev_complete_rev: float | None = None
    prev_complete_orders: int | None = None

    for _, row in df.iterrows():
        obs_date = str(row["obs_date_str"])
        total_orders = int(row["total_orders"])
        total_revenue = float(row["total_revenue"])
        aov = float(row["average_order_value"])
        failed_orders = int(row["failed_orders"])

        cov_raw = row.get("coverage_hours")
        coverage_hours = round(float(cov_raw), 2) if pd.notna(cov_raw) else None
        first_hr = int(row["first_hour_utc"]) if pd.notna(row.get("first_hour_utc")) else None
        last_hr = int(row["last_hour_utc"]) if pd.notna(row.get("last_hour_utc")) else None

        is_complete = 1
        reason = "Complete UTC day coverage verified"

        if reference_now_utc is not None:
            ref_utc = reference_now_utc.astimezone(UTC)
            ref_date_str = ref_utc.date().isoformat()
            if obs_date > ref_date_str:
                is_complete = 0
                reason = f"Future/shifted date beyond reference UTC date {ref_date_str}"
            elif obs_date == ref_date_str and ref_utc.hour < 23:
                is_complete = 0
                reason = (
                    f"Current UTC business day ({obs_date}) is still in progress "
                    f"(as of {ref_utc.strftime('%H:%M')} UTC)"
                )

        if is_complete == 1 and coverage_hours is not None:
            if coverage_hours < min_coverage_hours:
                is_complete = 0
                reason = (
                    f"Partial source coverage ({coverage_hours:.1f}h < "
                    f"{min_coverage_hours:.1f}h minimum)"
                )
            elif obs_date == max_date_str and last_hr is not None and last_hr < min_max_hour_utc:
                is_complete = 0
                reason = (
                    f"Latest UTC day watermark ({last_hr:02d}:xx UTC) precedes "
                    f"end-of-day threshold ({min_max_hour_utc:02d}:00 UTC)"
                )
            elif (
                obs_date == min_date_str
                and first_hr is not None
                and first_hr > int(24 - min_coverage_hours)
            ):
                is_complete = 0
                reason = (
                    f"Boundary start day begins late ({first_hr:02d}:xx UTC), "
                    "resulting in incomplete daily coverage"
                )
        elif is_complete == 1 and coverage_hours is None:
            reason = "Gold-only extract (Silver coverage timestamps unavailable)"

        if is_complete == 1:
            rev_change = (
                round(((total_revenue - prev_complete_rev) / prev_complete_rev) * 100.0, 4)
                if prev_complete_rev and prev_complete_rev > 0
                else 0.0
            )
            vol_change = (
                round(((total_orders - prev_complete_orders) / prev_complete_orders) * 100.0, 4)
                if prev_complete_orders and prev_complete_orders > 0
                else 0.0
            )
            prev_complete_rev = total_revenue
            prev_complete_orders = total_orders
        else:
            rev_change = 0.0
            vol_change = 0.0

        records.append(
            TelemetryObservationRecord(
                observation_id=f"live-biz-daily_revenue_mart-{obs_date}",
                observation_kind="BUSINESS",
                pipeline_name="daily_revenue_mart",
                observation_timestamp=f"{obs_date}T23:59:59+00:00",
                observation_date=obs_date,
                source_type="LIVE",
                scenario_name="live_gold_mart" if is_complete == 1 else "partial_day_excluded",
                anomaly_label=None,
                total_orders=total_orders,
                total_revenue=round(total_revenue, 2),
                average_order_value=round(aov, 2),
                failed_orders=failed_orders,
                revenue_change_percentage=rev_change,
                order_volume_change_percentage=vol_change,
                is_complete_day=is_complete,
                completeness_reason=reason,
                source_coverage_hours=coverage_hours,
                timezone_name="UTC",
                execution_provenance=execution_provenance,
                business_data_provenance=business_data_provenance,
                metadata={
                    "gold_source": str(gold_path),
                    "live": True,
                    "first_event_utc": str(row.get("first_event_utc"))
                    if pd.notna(row.get("first_event_utc"))
                    else None,
                    "last_event_utc": str(row.get("last_event_utc"))
                    if pd.notna(row.get("last_event_utc"))
                    else None,
                },
            )
        )
    return records


def _format_business_explanation(
    is_anomaly: bool,
    anomaly_type: str,
    top_signals: list[dict[str, Any]],
) -> str:
    if not is_anomaly or not top_signals:
        return "Daily business metrics are within historical rolling baseline ranges."
    primary = top_signals[0]
    metric = primary["metric"]
    obs = primary["observed"]
    med = primary["baseline_median"]
    pct = primary["pct_diff"]
    scope = primary.get("comparison_scope", "all_days")
    direction = "above" if obs >= med else "below"
    factors = ", ".join(s["metric"] for s in top_signals[:3])
    return (
        f"Detected abnormal behaviour ({anomaly_type}): '{metric}' observed at {obs:,.2f} "
        f"vs expected {scope} median {med:,.2f} ({pct:+.1f}%, {direction} baseline). "
        f"Possible contributing factors: unusual shifts in {factors}. "
        "Root cause status: unconfirmed (statistical deviation does not establish root cause)."
    )


class BusinessMetricsDetector:
    """Weekday-aware rolling robust statistical anomaly detector for complete business days."""

    detector_name = "business_metrics_robust_z"
    version = "biz-stat-v2.1"

    def __init__(self, settings: BusinessMetricsDetectorSettings) -> None:
        self.settings = settings

    def score_dataframe(
        self,
        observations_df: pd.DataFrame,
        *,
        target_indices: list[int] | None = None,
    ) -> list[BusinessMetricDetectionResult]:
        """Evaluate complete business days strictly against prior complete historical days."""
        if observations_df.empty:
            return []

        df = observations_df.sort_values("observation_date", kind="mergesort").reset_index(
            drop=True
        )
        if "is_complete_day" not in df.columns:
            df["is_complete_day"] = 1
        if "completeness_reason" not in df.columns:
            df["completeness_reason"] = "Complete UTC day coverage verified"

        dates_dt = pd.to_datetime(df["observation_date"], errors="coerce")
        is_weekend_series = dates_dt.dt.day_of_week >= 5

        metrics = [m for m in self.settings.monitored_metrics if m in df.columns]
        indices_to_score = (
            set(target_indices) if target_indices is not None else set(range(len(df)))
        )

        results: list[BusinessMetricDetectionResult] = []
        for idx in range(len(df)):
            if idx not in indices_to_score:
                continue

            row = df.iloc[idx]
            obs_id = str(row["observation_id"])
            obs_date = str(row["observation_date"])
            is_complete = int(row.get("is_complete_day") or 0) == 1
            comp_reason = (
                str(row.get("completeness_reason"))
                if pd.notna(row.get("completeness_reason"))
                else None
            )

            # Never score incomplete partial days as business anomalies
            if not is_complete:
                results.append(
                    BusinessMetricDetectionResult(
                        observation_id=obs_id,
                        observation_date=obs_date,
                        anomaly_score=0.0,
                        threshold=self.settings.robust_z_threshold,
                        is_anomaly=False,
                        anomaly_type="INCOMPLETE_DAY_EXCLUDED",
                        is_complete_day=False,
                        completeness_reason=comp_reason,
                        observed_value=None,
                        expected_value=None,
                        percentage_deviation=None,
                        top_signals=[],
                        observed_metrics={},
                        baseline_metrics={},
                        explanation=(
                            f"Excluded from business anomaly evaluation because day {obs_date} "
                            f"is incomplete: {comp_reason or 'partial day coverage'}."
                        ),
                    )
                )
                continue

            # Exclude incomplete days from historical baseline window
            prior_all = df.iloc[:idx]
            prior_complete = prior_all[prior_all["is_complete_day"].astype(int) == 1]
            prior_df = prior_complete.iloc[-self.settings.window_size :]
            has_date = pd.notna(dates_dt.iloc[idx])
            curr_weekend = bool(is_weekend_series.iloc[idx]) if has_date else False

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
                    prior_weekend = is_weekend_series.loc[prior_df.index]
                    group_mask = valid_mask & (prior_weekend == curr_weekend)
                    if int(group_mask.sum()) >= self.settings.min_weekday_observations:
                        prior_vals = prior_series.loc[group_mask].to_numpy()
                        scope = "weekend" if curr_weekend else "weekday"
                    else:
                        prior_vals = prior_series.loc[valid_mask].to_numpy()
                        scope = "all_complete_days"
                else:
                    prior_vals = prior_series.loc[valid_mask].to_numpy()
                    scope = "all_complete_days"

                z_score, stats = compute_robust_z(
                    val_f,
                    prior_vals,
                    metric_name=metric,
                    zero_mad_std_floor=1e-6,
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
                        "comparison_scope": scope,
                    }
                )

            signals.sort(key=lambda s: s["robust_z"], reverse=True)
            top_signals = signals[:3]
            max_z = top_signals[0]["robust_z"] if top_signals else 0.0
            is_anomaly = max_z >= self.settings.robust_z_threshold
            anomaly_type = (
                _BIZ_METRIC_TO_TYPE.get(top_signals[0]["metric"], "BUSINESS_ANOMALY")
                if is_anomaly and top_signals
                else "NORMAL"
            )
            primary = top_signals[0] if top_signals else None
            explanation = _format_business_explanation(is_anomaly, anomaly_type, top_signals)

            results.append(
                BusinessMetricDetectionResult(
                    observation_id=obs_id,
                    observation_date=obs_date,
                    anomaly_score=round(float(max_z), 4),
                    threshold=self.settings.robust_z_threshold,
                    is_anomaly=is_anomaly,
                    anomaly_type=anomaly_type,
                    is_complete_day=True,
                    completeness_reason=comp_reason,
                    observed_value=primary["observed"] if primary else None,
                    expected_value=primary["baseline_median"] if primary else None,
                    percentage_deviation=primary["pct_diff"] if primary else None,
                    top_signals=top_signals,
                    observed_metrics=observed_metrics,
                    baseline_metrics=baseline_metrics,
                    explanation=explanation,
                )
            )
        return results
