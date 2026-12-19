"""Source-isolated anomaly scoring, explainability, and incident integration."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pandas as pd

from traceguard.anomaly_detection.business_metrics import (
    BusinessMetricsDetector,
    extract_live_business_observations,
)
from traceguard.anomaly_detection.isolation_forest import IsolationForestEngine
from traceguard.anomaly_detection.statistical import StatisticalDetector
from traceguard.anomaly_detection.telemetry_generator import (
    build_live_pipeline_observation,
    split_chronological_three_way,
)
from traceguard.config.loader import TraceGuardConfig
from traceguard.config.models import (
    DetectorOperationalStatus,
    SeverityThresholdsConfig,
)
from traceguard.metadata.ml_repository import (
    AnomalyMetadataRepository,
    AnomalyScoreRecord,
)
from traceguard.metadata.repository import IncidentRecord, MetadataRepository
from traceguard.streaming.models import EventType
from traceguard.streaming.service import emit_traceguard_event

_SEVERITY_ORDER: dict[str, int] = {
    "LOW": 1,
    "MEDIUM": 2,
    "HIGH": 3,
    "CRITICAL": 4,
}

_INVESTIGATION_GUIDES: dict[str, str] = {
    "VOLUME_DROP": (
        "Inspect upstream raw input files and source producer delivery completeness; "
        "compare current record count against prior runs."
    ),
    "VOLUME_SPIKE": (
        "Check upstream ingestion batches for unexpected backfill replays, duplicate file "
        "drops, or sudden traffic surges."
    ),
    "LATENCY_SPIKE": (
        "Inspect pipeline logs, I/O bottlenecks, and Parquet/DuckDB query duration for "
        "resource contention."
    ),
    "NULL_SPIKE": (
        "Inspect quarantine Parquet records and recent upstream producer changes for missing "
        "fields or broken serialization."
    ),
    "DUPLICATE_BURST": (
        "Check quarantine duplicate keys and upstream delivery retries for idempotency gaps."
    ),
    "OUTPUT_DROP": (
        "Compare Bronze vs Silver record counts and review quality check failures causing high "
        "quarantine rates."
    ),
    "SCHEMA_DRIFT": (
        "Compare current schema fingerprint against previous runs and check upstream schema "
        "contracts."
    ),
    "REVENUE_ANOMALY": (
        "Review Gold daily revenue breakdown, order volume, and average order value alongside "
        "upstream order ingestion completeness."
    ),
    "ORDER_VOLUME_ANOMALY": (
        "Inspect daily order counts, payment status distribution, and upstream orders ingestion "
        "telemetry."
    ),
    "AOV_ANOMALY": (
        "Inspect transaction_amount distribution in Silver orders for pricing, discount, or "
        "outlier shifts."
    ),
}


@dataclass(frozen=True)
class LiveBaselineReadiness:
    """Readiness status for LIVE anomaly scoring on a single pipeline or stream."""

    pipeline_name: str
    stream_kind: str  # PIPELINE | BUSINESS
    available_observations: int
    minimum_required: int
    live_model_trained: bool
    status: str  # READY | INSUFFICIENT_LIVE_BASELINE
    message: str


@dataclass(frozen=True)
class DetectionBatchResult:
    """Complete result returned by AnomalyScoringService.detect_with_status."""

    source_type: str
    scores: list[AnomalyScoreRecord] = field(default_factory=list)
    readiness: list[LiveBaselineReadiness] = field(default_factory=list)

    @property
    def anomalies(self) -> list[AnomalyScoreRecord]:
        return [s for s in self.scores if s.is_anomaly == 1]


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def assign_severity(
    score: float,
    threshold: float,
    settings: SeverityThresholdsConfig,
    *,
    is_anomaly: bool,
) -> str:
    """Assign LOW/MEDIUM/HIGH/CRITICAL severity from normalized excess over threshold."""
    if not is_anomaly:
        return "LOW"
    if threshold > 0.5:
        ratio = score / threshold
    else:
        ratio = 1.0 + max(0.0, score - threshold) / max(abs(threshold), 0.05)

    if ratio <= settings.low_max_ratio:
        return "LOW"
    if ratio <= settings.medium_max_ratio:
        return "MEDIUM"
    if ratio <= settings.high_max_ratio:
        return "HIGH"
    return "CRITICAL"


def _build_structured_explanation(
    *,
    is_anomaly: bool,
    detector_name: str,
    anomaly_type: str,
    top_signals: list[dict[str, Any]],
) -> str:
    if not is_anomaly:
        return f"{detector_name} observed metrics within calibrated historical baseline."
    if not top_signals:
        return (
            f"Detected abnormal behaviour ({anomaly_type}) by {detector_name}. "
            "Possible contributing factors: multivariate deviation across monitored metrics. "
            "Confirmed root cause: unconfirmed (statistical/ML detection does not establish cause)."
        )

    factors = []
    for sig in top_signals[:3]:
        factors.append(
            f"{sig['metric']}={sig['observed']} vs expected {sig['baseline_median']} "
            f"({sig.get('pct_diff', 0.0):+.1f}%)"
        )
    return (
        f"Detected abnormal behaviour ({anomaly_type}) by {detector_name}. "
        f"Possible contributing factors: {'; '.join(factors)}. "
        "Confirmed root cause: unconfirmed (signals indicate deviation, not proven root cause)."
    )


def _recommended_investigation(anomaly_type: str) -> str:
    return _INVESTIGATION_GUIDES.get(
        anomaly_type,
        "Review recent pipeline telemetry, quality check results, and upstream data inputs.",
    )


def _should_open_incident(severity: str, min_severity: str) -> bool:
    return _SEVERITY_ORDER.get(severity, 0) >= _SEVERITY_ORDER.get(min_severity, 2)


class AnomalyScoringService:
    """Coordinates source-isolated ML, statistical, and business detectors."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.anomaly_cfg = config.anomaly_config
        self.meta_repo = MetadataRepository(config.storage.metadata_db)
        self.anomaly_repo = AnomalyMetadataRepository(config.storage.metadata_db)
        self.if_engine = IsolationForestEngine(self.anomaly_cfg, config.storage.models_dir)
        self.stat_detector = StatisticalDetector(self.anomaly_cfg.statistical_detector)
        self.biz_detector = BusinessMetricsDetector(self.anomaly_cfg.business_metrics_detector)

    def sync_live_observations(
        self,
        *,
        reference_now_utc: datetime | None = None,
    ) -> tuple[int, int]:
        """Extract LIVE observations from Phase 1 pipeline_runs and Gold Parquet."""
        exec_prov = self.anomaly_cfg.provenance.execution_observation_provenance.value
        biz_prov = self.anomaly_cfg.provenance.business_data_provenance.value

        runs = self.meta_repo.list_runs(limit=1000)
        op_records = []
        for run_row in runs:
            if run_row.get("execution_status") == "RUNNING":
                continue
            checks = self.meta_repo.list_quality_results(run_id=run_row["run_id"], limit=100)
            fail_count = sum(1 for c in checks if c.get("check_status") == "FAIL")
            op_records.append(
                build_live_pipeline_observation(
                    run_row,
                    quality_failures=fail_count,
                    execution_provenance=exec_prov,
                    business_data_provenance=biz_prov,
                )
            )

        if op_records:
            self.anomaly_repo.upsert_telemetry_observations(op_records)

        gold_cfg = self.config.pipelines_config.pipelines.get("daily_revenue_mart")
        orders_cfg = self.config.pipelines_config.pipelines.get("orders_ingestion")
        gold_path = self.config.storage.gold_dir / (
            gold_cfg.gold_file if gold_cfg and gold_cfg.gold_file else "daily_revenue.parquet"
        )
        orders_silver_path = self.config.storage.silver_dir / (
            orders_cfg.silver_file if orders_cfg and orders_cfg.silver_file else "orders.parquet"
        )
        biz_cfg = self.anomaly_cfg.business_metrics_detector
        biz_records = extract_live_business_observations(
            gold_path,
            orders_silver_path,
            min_coverage_hours=biz_cfg.min_complete_day_coverage_hours,
            min_max_hour_utc=biz_cfg.min_complete_day_max_hour_utc,
            reference_now_utc=reference_now_utc,
            execution_provenance=exec_prov,
            business_data_provenance=biz_prov,
        )
        self.anomaly_repo.clear_live_business_telemetry()
        if biz_records:
            self.anomaly_repo.upsert_telemetry_observations(biz_records)

        return len(op_records), len(biz_records)

    def assess_live_readiness(self) -> list[LiveBaselineReadiness]:
        """Inspect LIVE observation counts and LIVE-trained model availability per stream."""
        min_live = self.anomaly_cfg.training.minimum_live_baseline_observations
        readiness: list[LiveBaselineReadiness] = []

        for pipeline_name in self.config.pipelines_config.pipelines:
            live_rows = self.anomaly_repo.list_telemetry_observations(
                observation_kind="PIPELINE",
                pipeline_name=pipeline_name,
                source_type="LIVE",
                ascending=True,
                limit=5000,
            )
            live_model = self.anomaly_repo.get_active_model(
                pipeline_name,
                self.if_engine.algorithm_name,
                source_type="LIVE",
            )
            count = len(live_rows)
            if count < min_live:
                readiness.append(
                    LiveBaselineReadiness(
                        pipeline_name=pipeline_name,
                        stream_kind="PIPELINE",
                        available_observations=count,
                        minimum_required=min_live,
                        live_model_trained=live_model is not None,
                        status="INSUFFICIENT_LIVE_BASELINE",
                        message=(
                            f"Only {count}/{min_live} LIVE runs available for '{pipeline_name}'. "
                            "Simulated baselines are never substituted."
                        ),
                    )
                )
            else:
                readiness.append(
                    LiveBaselineReadiness(
                        pipeline_name=pipeline_name,
                        stream_kind="PIPELINE",
                        available_observations=count,
                        minimum_required=min_live,
                        live_model_trained=live_model is not None,
                        status="READY",
                        message=(
                            f"{count} LIVE runs available (min {min_live}); "
                            f"LIVE IF model={'trained' if live_model else 'not trained yet'}."
                        ),
                    )
                )

        biz_rows = self.anomaly_repo.list_telemetry_observations(
            observation_kind="BUSINESS",
            source_type="LIVE",
            ascending=True,
            limit=5000,
        )
        complete_biz = [r for r in biz_rows if int(r.get("is_complete_day") or 0) == 1]
        min_biz_live = max(
            self.anomaly_cfg.training.minimum_live_baseline_observations,
            self.anomaly_cfg.business_metrics_detector.min_observations + 1,
        )
        if len(complete_biz) < min_biz_live:
            readiness.append(
                LiveBaselineReadiness(
                    pipeline_name="daily_revenue_mart (business)",
                    stream_kind="BUSINESS",
                    available_observations=len(complete_biz),
                    minimum_required=min_biz_live,
                    live_model_trained=False,
                    status="INSUFFICIENT_LIVE_BASELINE",
                    message=(
                        f"Only {len(complete_biz)}/{min_biz_live} complete LIVE business days "
                        "available for reliable rolling baseline scoring."
                    ),
                )
            )
        else:
            readiness.append(
                LiveBaselineReadiness(
                    pipeline_name="daily_revenue_mart (business)",
                    stream_kind="BUSINESS",
                    available_observations=len(complete_biz),
                    minimum_required=min_biz_live,
                    live_model_trained=True,
                    status="READY",
                    message=(
                        f"{len(complete_biz)} complete LIVE business days available "
                        f"(min {min_biz_live})."
                    ),
                )
            )
        return readiness

    def detect_with_status(
        self,
        *,
        source: str = "simulated",
        reference_now_utc: datetime | None = None,
    ) -> DetectionBatchResult:
        """Run source-isolated anomaly detection and return scores plus readiness status."""
        source_upper = source.upper()
        if source_upper not in {"SIMULATED", "LIVE"}:
            raise ValueError("source must be 'simulated' or 'live'.")

        if source_upper == "LIVE":
            self.sync_live_observations(reference_now_utc=reference_now_utc)

        readiness = self.assess_live_readiness() if source_upper == "LIVE" else []
        readiness_map = {r.pipeline_name: r for r in readiness}

        all_scores: list[AnomalyScoreRecord] = []
        now_ts = _utc_now_iso()
        sev_cfg = self.anomaly_cfg.severity_thresholds
        sim_cfg = self.anomaly_cfg.simulation
        exec_prov = (
            "SIMULATED_TELEMETRY"
            if source_upper == "SIMULATED"
            else self.anomaly_cfg.provenance.execution_observation_provenance.value
        )
        biz_prov = (
            "SYNTHETIC_DEMO"
            if source_upper == "SIMULATED"
            else self.anomaly_cfg.provenance.business_data_provenance.value
        )

        # 1. Operational Pipeline Detection
        for pipeline_name in self.config.pipelines_config.pipelines:
            target_rows = self.anomaly_repo.list_telemetry_observations(
                observation_kind="PIPELINE",
                pipeline_name=pipeline_name,
                source_type=source_upper,
                ascending=True,
                limit=5000,
            )
            if not target_rows:
                continue

            target_df = pd.DataFrame(target_rows)
            if source_upper == "SIMULATED":
                train_df, cal_df, holdout_df = split_chronological_three_way(
                    target_df,
                    train_ratio=sim_cfg.train_ratio,
                    calibration_ratio=sim_cfg.calibration_ratio,
                )
                holdout_start = len(train_df) + len(cal_df)
                eval_indices = list(range(holdout_start, len(target_df)))
                combined_df = target_df.sort_values(
                    "observation_timestamp", kind="mergesort"
                ).reset_index(drop=True)
                detection_source = "simulated_holdout"
            else:
                pipe_ready = readiness_map.get(pipeline_name)
                if pipe_ready is not None and pipe_ready.status == "INSUFFICIENT_LIVE_BASELINE":
                    # Never fall back to simulated baselines; record explicit insufficient status
                    latest_live = target_df.iloc[-1]
                    all_scores.append(
                        AnomalyScoreRecord(
                            anomaly_id=f"anom-{uuid.uuid4().hex[:10]}",
                            observation_id=str(latest_live["observation_id"]),
                            pipeline_name=pipeline_name,
                            detector_name="live_baseline_gate",
                            model_version="n/a",
                            anomaly_score=0.0,
                            configured_threshold=0.0,
                            severity="LOW",
                            anomaly_type="INSUFFICIENT_LIVE_BASELINE",
                            is_anomaly=0,
                            detector_status="INSUFFICIENT_LIVE_BASELINE",
                            observed_value=float(pipe_ready.available_observations),
                            expected_value=float(pipe_ready.minimum_required),
                            percentage_deviation=0.0,
                            detection_timestamp=now_ts,
                            contributing_signals=[],
                            observed_metrics={
                                "available_live_observations": pipe_ready.available_observations
                            },
                            baseline_metrics={
                                "minimum_live_baseline_observations": pipe_ready.minimum_required
                            },
                            explanation=pipe_ready.message,
                            recommended_investigation=(
                                "Continue accumulating normal LIVE pipeline executions until the "
                                "minimum live baseline requirement is satisfied."
                            ),
                            detection_source="live_baseline_gate",
                            source_type="LIVE",
                            execution_provenance=exec_prov,
                            business_data_provenance=biz_prov,
                        )
                    )
                    continue

                combined_df = target_df.sort_values(
                    "observation_timestamp", kind="mergesort"
                ).reset_index(drop=True)
                stat_min = self.anomaly_cfg.statistical_detector.min_observations
                eval_indices = list(range(stat_min, len(combined_df)))
                detection_source = "live_execution"

            if not eval_indices:
                continue

            if_gov_status = self.anomaly_cfg.detector_status(pipeline_name, "isolation_forest")
            if if_gov_status != DetectorOperationalStatus.DISABLED:
                if_results = self.if_engine.score_observations(
                    pipeline_name,
                    combined_df,
                    self.anomaly_repo,
                    source_type=source_upper,
                    target_indices=eval_indices,
                )
                for res in if_results:
                    sev = assign_severity(
                        res.anomaly_score,
                        res.threshold,
                        sev_cfg,
                        is_anomaly=res.is_anomaly,
                    )
                    row_meta = combined_df.loc[
                        combined_df["observation_id"] == res.observation_id
                    ].iloc[0]
                    primary = res.top_signals[0] if res.top_signals else None
                    score_rec = AnomalyScoreRecord(
                        anomaly_id=f"anom-{uuid.uuid4().hex[:10]}",
                        observation_id=res.observation_id,
                        pipeline_name=pipeline_name,
                        detector_name="isolation_forest",
                        model_version=res.model_version,
                        anomaly_score=res.anomaly_score,
                        configured_threshold=res.threshold,
                        severity=sev,
                        anomaly_type=res.anomaly_type,
                        is_anomaly=1 if res.is_anomaly else 0,
                        detector_status="SCORED",
                        detector_operational_status=if_gov_status.value,
                        observed_value=primary["observed"] if primary else None,
                        expected_value=primary["baseline_median"] if primary else None,
                        percentage_deviation=primary["pct_diff"] if primary else None,
                        detection_timestamp=now_ts,
                        contributing_signals=res.top_signals,
                        observed_metrics=res.observed_metrics,
                        baseline_metrics=res.baseline_metrics,
                        explanation=_build_structured_explanation(
                            is_anomaly=res.is_anomaly,
                            detector_name="isolation_forest",
                            anomaly_type=res.anomaly_type,
                            top_signals=res.top_signals,
                        ),
                        recommended_investigation=_recommended_investigation(res.anomaly_type),
                        detection_source=detection_source,
                        source_type=source_upper,
                        execution_provenance=exec_prov,
                        business_data_provenance=biz_prov,
                    )
                    if (
                        source_upper == "LIVE"
                        and res.is_anomaly
                        and if_gov_status == DetectorOperationalStatus.ACTIVE
                    ):
                        score_rec.incident_id = self._maybe_create_live_incident(
                            score_rec,
                            run_id=row_meta.get("source_run_id"),
                        )
                    all_scores.append(score_rec)

            stat_gov_status = self.anomaly_cfg.detector_status(
                pipeline_name, self.stat_detector.detector_name
            )
            if stat_gov_status != DetectorOperationalStatus.DISABLED:
                stat_results = self.stat_detector.score_dataframe(
                    combined_df,
                    pipeline_name=pipeline_name,
                    target_indices=eval_indices,
                )
                for res in stat_results:
                    sev = assign_severity(
                        res.anomaly_score,
                        res.threshold,
                        sev_cfg,
                        is_anomaly=res.is_anomaly,
                    )
                    row_meta = combined_df.loc[
                        combined_df["observation_id"] == res.observation_id
                    ].iloc[0]
                    primary = res.top_signals[0] if res.top_signals else None
                    score_rec = AnomalyScoreRecord(
                        anomaly_id=f"anom-{uuid.uuid4().hex[:10]}",
                        observation_id=res.observation_id,
                        pipeline_name=pipeline_name,
                        detector_name=self.stat_detector.detector_name,
                        model_version=self.stat_detector.version,
                        anomaly_score=res.anomaly_score,
                        configured_threshold=res.threshold,
                        severity=sev,
                        anomaly_type=res.anomaly_type,
                        is_anomaly=1 if res.is_anomaly else 0,
                        detector_status="SCORED",
                        detector_operational_status=stat_gov_status.value,
                        observed_value=primary["observed"] if primary else None,
                        expected_value=primary["baseline_median"] if primary else None,
                        percentage_deviation=primary["pct_diff"] if primary else None,
                        detection_timestamp=now_ts,
                        contributing_signals=res.top_signals,
                        observed_metrics=res.observed_metrics,
                        baseline_metrics=res.baseline_metrics,
                        explanation=_build_structured_explanation(
                            is_anomaly=res.is_anomaly,
                            detector_name=self.stat_detector.detector_name,
                            anomaly_type=res.anomaly_type,
                            top_signals=res.top_signals,
                        ),
                        recommended_investigation=_recommended_investigation(res.anomaly_type),
                        detection_source=detection_source,
                        source_type=source_upper,
                        execution_provenance=exec_prov,
                        business_data_provenance=biz_prov,
                    )
                    if (
                        source_upper == "LIVE"
                        and res.is_anomaly
                        and stat_gov_status == DetectorOperationalStatus.ACTIVE
                    ):
                        score_rec.incident_id = self._maybe_create_live_incident(
                            score_rec,
                            run_id=row_meta.get("source_run_id"),
                        )
                    all_scores.append(score_rec)

        # 2. Business Metrics Detection (strictly complete days + source-isolated)
        biz_gov_status = self.anomaly_cfg.detector_status(
            "daily_revenue_mart", self.biz_detector.detector_name
        )
        if biz_gov_status != DetectorOperationalStatus.DISABLED:
            biz_rows = self.anomaly_repo.list_telemetry_observations(
                observation_kind="BUSINESS",
                source_type=source_upper,
                ascending=True,
                limit=5000,
            )
            if biz_rows:
                biz_df = pd.DataFrame(biz_rows).sort_values(
                    "observation_date", kind="mergesort"
                ).reset_index(drop=True)

                if source_upper == "SIMULATED":
                    train_b, cal_b, _ = split_chronological_three_way(
                        biz_df,
                        train_ratio=sim_cfg.train_ratio,
                        calibration_ratio=sim_cfg.calibration_ratio,
                        sort_col="observation_date",
                    )
                    biz_indices = list(range(len(train_b) + len(cal_b), len(biz_df)))
                    biz_det_source = "simulated_holdout"
                else:
                    biz_ready = readiness_map.get("daily_revenue_mart (business)")
                    if biz_ready is not None and biz_ready.status == "INSUFFICIENT_LIVE_BASELINE":
                        latest_biz = biz_df.iloc[-1]
                        all_scores.append(
                            AnomalyScoreRecord(
                                anomaly_id=f"anom-{uuid.uuid4().hex[:10]}",
                                observation_id=str(latest_biz["observation_id"]),
                                pipeline_name="daily_revenue_mart",
                                detector_name="live_business_baseline_gate",
                                model_version="n/a",
                                anomaly_score=0.0,
                                configured_threshold=0.0,
                                severity="LOW",
                                anomaly_type="INSUFFICIENT_LIVE_BASELINE",
                                is_anomaly=0,
                                detector_status="INSUFFICIENT_LIVE_BASELINE",
                                observed_value=float(biz_ready.available_observations),
                                expected_value=float(biz_ready.minimum_required),
                                percentage_deviation=0.0,
                                detection_timestamp=now_ts,
                                contributing_signals=[],
                                observed_metrics={
                                    "complete_live_days": biz_ready.available_observations
                                },
                                baseline_metrics={
                                    "minimum_required_days": biz_ready.minimum_required
                                },
                                explanation=biz_ready.message,
                                recommended_investigation=(
                                    "Accumulate additional complete UTC Gold daily records before "
                                    "enabling live business anomaly alerts."
                                ),
                                detection_source="live_baseline_gate",
                                source_type="LIVE",
                                execution_provenance=exec_prov,
                                business_data_provenance=biz_prov,
                            )
                        )
                        biz_indices = []
                    else:
                        biz_indices = list(range(len(biz_df)))
                        biz_det_source = "live_gold_mart"

                if biz_indices:
                    biz_results = self.biz_detector.score_dataframe(
                        biz_df,
                        target_indices=biz_indices,
                    )
                    latest_mart_runs = self.meta_repo.list_runs(
                        limit=1, pipeline_name="daily_revenue_mart"
                    )
                    mart_run_id = latest_mart_runs[0]["run_id"] if latest_mart_runs else None

                    for res in biz_results:
                        sev = assign_severity(
                            res.anomaly_score,
                            res.threshold,
                            sev_cfg,
                            is_anomaly=res.is_anomaly,
                        )
                        det_status = (
                            "SCORED" if res.is_complete_day else "INCOMPLETE_DAY_EXCLUDED"
                        )
                        det_src = (
                            biz_det_source if res.is_complete_day else "completeness_gate"
                        )
                        score_rec = AnomalyScoreRecord(
                            anomaly_id=f"anom-{uuid.uuid4().hex[:10]}",
                            observation_id=res.observation_id,
                            pipeline_name="daily_revenue_mart",
                            detector_name=self.biz_detector.detector_name,
                            model_version=self.biz_detector.version,
                            anomaly_score=res.anomaly_score,
                            configured_threshold=res.threshold,
                            severity=sev,
                            anomaly_type=res.anomaly_type,
                            is_anomaly=1 if res.is_anomaly else 0,
                            detector_status=det_status,
                            detector_operational_status=biz_gov_status.value,
                            observed_value=res.observed_value,
                            expected_value=res.expected_value,
                            percentage_deviation=res.percentage_deviation,
                            detection_timestamp=now_ts,
                            contributing_signals=res.top_signals,
                            observed_metrics=res.observed_metrics,
                            baseline_metrics=res.baseline_metrics,
                            explanation=res.explanation,
                            recommended_investigation=_recommended_investigation(
                                res.anomaly_type
                            ),
                            detection_source=det_src,
                            source_type=source_upper,
                            execution_provenance=exec_prov,
                            business_data_provenance=biz_prov,
                        )
                        if (
                            source_upper == "LIVE"
                            and res.is_anomaly
                            and res.is_complete_day
                            and biz_gov_status == DetectorOperationalStatus.ACTIVE
                        ):
                            score_rec.incident_id = self._maybe_create_live_incident(
                                score_rec,
                                run_id=mart_run_id,
                            )
                        all_scores.append(score_rec)

        self.anomaly_repo.upsert_anomaly_scores(all_scores)
        for score_rec in all_scores:
            if (
                score_rec.is_anomaly == 1
                and score_rec.detector_operational_status
                != DetectorOperationalStatus.DISABLED.value
            ):
                emit_traceguard_event(
                    self.config,
                    event_type=EventType.ANOMALY_DETECTED,
                    event_source="traceguard.anomaly_detection.scoring",
                    pipeline_name=score_rec.pipeline_name,
                    incident_id=score_rec.incident_id,
                    execution_provenance=score_rec.execution_provenance,
                    business_data_provenance=score_rec.business_data_provenance,
                    correlation_id=score_rec.observation_id,
                    payload={
                        "anomaly_id": score_rec.anomaly_id,
                        "detector_name": score_rec.detector_name,
                        "severity": score_rec.severity,
                        "anomaly_score": score_rec.anomaly_score,
                        "anomaly_type": score_rec.anomaly_type,
                        "detector_operational_status": score_rec.detector_operational_status,
                    },
                )
        return DetectionBatchResult(
            source_type=source_upper,
            scores=all_scores,
            readiness=readiness,
        )

    def detect_and_persist(
        self,
        *,
        source: str = "simulated",
        anomalies_only_return: bool = False,
        reference_now_utc: datetime | None = None,
    ) -> list[AnomalyScoreRecord]:
        """Run detection and return scored records (backward-compatible wrapper)."""
        batch = self.detect_with_status(
            source=source,
            reference_now_utc=reference_now_utc,
        )
        if anomalies_only_return:
            return batch.anomalies
        return batch.scores

    def _maybe_create_live_incident(
        self,
        score: AnomalyScoreRecord,
        *,
        run_id: str | None,
    ) -> str | None:
        """Create a LIVE incident only for scored LIVE anomalies, preventing duplicates."""
        if score.source_type != "LIVE" or score.detector_status != "SCORED":
            return None
        if score.detector_operational_status != DetectorOperationalStatus.ACTIVE.value:
            return None
        if score.is_anomaly != 1:
            return None
        min_sev = self.anomaly_cfg.severity_thresholds.incident_min_severity
        if not _should_open_incident(score.severity, min_sev):
            return None
        if not run_id or not score.pipeline_name:
            return None

        existing = self.anomaly_repo.find_existing_incident_id(
            observation_id=score.observation_id,
            detector_name=score.detector_name,
        )
        if existing:
            return existing

        incident_id = f"inc-{uuid.uuid4().hex[:10]}"
        incident = IncidentRecord(
            incident_id=incident_id,
            pipeline_name=score.pipeline_name,
            run_id=str(run_id),
            incident_type=f"ML_{score.anomaly_type}",
            severity=score.severity,
            description=score.explanation,
            observed_at=score.detection_timestamp,
            incident_status="OPEN",
            evidence={
                "anomaly_id": score.anomaly_id,
                "observation_id": score.observation_id,
                "detector_name": score.detector_name,
                "model_version": score.model_version,
                "anomaly_score": score.anomaly_score,
                "configured_threshold": score.configured_threshold,
                "observed_value": score.observed_value,
                "expected_value": score.expected_value,
                "percentage_deviation": score.percentage_deviation,
                "observed_values": score.observed_metrics,
                "historical_baseline": score.baseline_metrics,
                "contributing_signals": score.contributing_signals,
                "recommended_investigation": score.recommended_investigation,
                "source_type": "LIVE",
                "detector_operational_status": score.detector_operational_status,
                "execution_provenance": score.execution_provenance,
                "business_data_provenance": score.business_data_provenance,
            },
        )
        self.meta_repo.create_incident(incident)
        emit_traceguard_event(
            self.config,
            event_type=EventType.INCIDENT_CREATED,
            event_source="traceguard.anomaly_detection.scoring",
            traceguard_run_id=str(run_id),
            pipeline_name=score.pipeline_name,
            incident_id=incident_id,
            execution_provenance=score.execution_provenance,
            business_data_provenance=score.business_data_provenance,
            correlation_id=str(run_id),
            payload={
                "incident_id": incident_id,
                "incident_type": incident.incident_type,
                "severity": incident.severity,
                "detector_name": score.detector_name,
            },
        )
        return incident_id
