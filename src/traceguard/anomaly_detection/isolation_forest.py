"""Source-isolated Isolation Forest engine with 3-way split & normal calibration."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from traceguard.anomaly_detection.features import (
    engineer_operational_features,
    validate_feature_list,
)
from traceguard.anomaly_detection.telemetry_generator import split_chronological_three_way
from traceguard.config.models import AnomalyDetectionConfig
from traceguard.metadata.ml_repository import AnomalyMetadataRepository, AnomalyModelRecord


class SourceMismatchError(ValueError):
    """Raised when a model trained on one source_type is used to score another."""


@dataclass(frozen=True)
class ModelTrainingOutcome:
    """Result returned after attempting to train a source-specific Isolation Forest."""

    pipeline_name: str
    source_type: str
    status: str  # TRAINED | INSUFFICIENT_DATA
    model_record: AnomalyModelRecord
    artifact_path: Path | None


@dataclass(frozen=True)
class IsolationForestScoreResult:
    """Scoring output and feature attribution for a single observation."""

    observation_id: str
    pipeline_name: str
    source_type: str
    model_version: str
    anomaly_score: float
    threshold: float
    is_anomaly: bool
    anomaly_type: str
    top_signals: list[dict[str, Any]]
    observed_metrics: dict[str, float]
    baseline_metrics: dict[str, float]


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _infer_if_anomaly_type(top_signal: dict[str, Any] | None) -> str:
    if not top_signal:
        return "OPERATIONAL_ANOMALY"
    feat = str(top_signal["metric"])
    obs = float(top_signal["observed"])
    med = float(top_signal["baseline_median"])
    if feat == "null_percentage":
        return "NULL_SPIKE"
    if feat == "duplicate_percentage":
        return "DUPLICATE_BURST"
    if feat == "schema_change_indicator":
        return "SCHEMA_DRIFT"
    if feat in {"log_records_read", "records_read_change_percentage"}:
        return "VOLUME_DROP" if obs < med else "VOLUME_SPIKE"
    if feat in {"log_records_written", "output_input_ratio"}:
        return "OUTPUT_DROP" if obs < med else "OUTPUT_ANOMALY"
    if feat in {"log_execution_duration", "execution_duration_change_percentage"}:
        return "LATENCY_SPIKE" if obs > med else "DURATION_ANOMALY"
    if feat == "records_per_second":
        return "THROUGHPUT_ANOMALY"
    return "OPERATIONAL_ANOMALY"


def _filter_normal_only(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty or "anomaly_label" not in df.columns:
        return df.reset_index(drop=True)
    mask = df["anomaly_label"].isna() | (
        pd.to_numeric(df["anomaly_label"], errors="coerce").fillna(0) == 0
    )
    return df.loc[mask].reset_index(drop=True)


class IsolationForestEngine:
    """Trains, calibrates, persists, and runs source-specific Isolation Forest models."""

    algorithm_name = "isolation_forest"

    def __init__(self, config: AnomalyDetectionConfig, models_dir: Path) -> None:
        self.config = config
        self.models_dir = models_dir

    def train_pipeline_model(
        self,
        pipeline_name: str,
        observations_df: pd.DataFrame,
        repository: AnomalyMetadataRepository,
        *,
        training_source_type: str = "SIMULATED",
    ) -> ModelTrainingOutcome:
        """Train and calibrate an Isolation Forest using non-overlapping normal windows."""
        source_upper = training_source_type.upper()
        if source_upper not in {"SIMULATED", "LIVE"}:
            raise ValueError("training_source_type must be 'SIMULATED' or 'LIVE'.")

        self.models_dir.mkdir(parents=True, exist_ok=True)
        feature_names = validate_feature_list(self.config.features_for_pipeline(pipeline_name))
        min_train = self.config.training.min_normal_observations
        min_cal = self.config.training.min_calibration_observations
        min_live_total = self.config.training.minimum_live_baseline_observations

        df = observations_df.copy()
        if not df.empty and "source_type" in df.columns:
            df = df[df["source_type"].astype(str).str.upper() == source_upper].copy()
        if not df.empty and "observation_timestamp" in df.columns:
            df = df.sort_values("observation_timestamp", kind="mergesort").reset_index(drop=True)

        train_raw, cal_raw, holdout_raw = split_chronological_three_way(
            df,
            train_ratio=self.config.simulation.train_ratio,
            calibration_ratio=self.config.simulation.calibration_ratio,
        )
        normal_train = _filter_normal_only(train_raw)
        normal_cal = _filter_normal_only(cal_raw)

        insufficient_reason: str | None = None
        if source_upper == "LIVE" and len(df) < min_live_total:
            insufficient_reason = (
                f"Insufficient LIVE observations for '{pipeline_name}': "
                f"found {len(df)}, require {min_live_total}."
            )
        elif len(normal_train) < min_train or len(normal_cal) < min_cal:
            insufficient_reason = (
                f"Insufficient normal training/calibration observations for '{pipeline_name}' "
                f"[{source_upper}]: train={len(normal_train)} (min {min_train}), "
                f"calibration={len(normal_cal)} (min {min_cal})."
            )

        exec_prov = (
            "SIMULATED_TELEMETRY"
            if source_upper == "SIMULATED"
            else self.config.provenance.execution_observation_provenance.value
        )
        biz_prov = (
            "SYNTHETIC_DEMO"
            if source_upper == "SIMULATED"
            else self.config.provenance.business_data_provenance.value
        )
        target_fpr = self.config.governance.target_false_positive_rate

        if insufficient_reason is not None:
            model_version = (
                f"{self.config.training.model_version_prefix}-{source_upper.lower()}-"
                f"{datetime.now(UTC).strftime('%Y%m%d%H%M%S')}"
            )
            record = AnomalyModelRecord(
                model_id=f"mdl-{uuid.uuid4().hex[:10]}",
                pipeline_name=pipeline_name,
                model_version=model_version,
                algorithm=self.algorithm_name,
                training_timestamp=_utc_now_iso(),
                training_source_type=source_upper,
                execution_provenance=exec_prov,
                business_data_provenance=biz_prov,
                training_observation_count=len(normal_train),
                calibration_observation_count=len(normal_cal),
                training_window_start=(
                    str(normal_train["observation_timestamp"].iloc[0])
                    if not normal_train.empty
                    else None
                ),
                training_window_end=(
                    str(normal_train["observation_timestamp"].iloc[-1])
                    if not normal_train.empty
                    else None
                ),
                calibration_window_start=(
                    str(normal_cal["observation_timestamp"].iloc[0])
                    if not normal_cal.empty
                    else None
                ),
                calibration_window_end=(
                    str(normal_cal["observation_timestamp"].iloc[-1])
                    if not normal_cal.empty
                    else None
                ),
                holdout_window_start=(
                    str(holdout_raw["observation_timestamp"].iloc[0])
                    if not holdout_raw.empty
                    else None
                ),
                holdout_window_end=(
                    str(holdout_raw["observation_timestamp"].iloc[-1])
                    if not holdout_raw.empty
                    else None
                ),
                calibration_threshold=None,
                target_false_positive_rate=target_fpr,
                observed_calibration_fpr=None,
                calibration_status="INSUFFICIENT_CALIBRATION",
                features=feature_names,
                hyperparameters=self.config.isolation_forest.model_dump(),
                artifact_path=None,
                status="INSUFFICIENT_DATA",
                status_message=insufficient_reason,
                is_active=0,
            )
            repository.save_anomaly_model(record)
            return ModelTrainingOutcome(
                pipeline_name=pipeline_name,
                source_type=source_upper,
                status="INSUFFICIENT_DATA",
                model_record=record,
                artifact_path=None,
            )

        # Combine normal_train + normal_cal chronologically for past-only rolling deltas;
        # fit ONLY on train slice and calibrate threshold ONLY on calibration slice.
        normal_combined = pd.concat([normal_train, normal_cal], ignore_index=True)
        features_combined = engineer_operational_features(
            normal_combined,
            feature_names=feature_names,
            baseline_window=self.config.features.rolling_baseline_window,
        )
        n_train = len(normal_train)
        x_train = features_combined.iloc[:n_train]
        x_cal = features_combined.iloc[n_train:]

        if_cfg = self.config.isolation_forest
        fp_target = if_cfg.false_positive_target
        sklearn_pipe = Pipeline(
            steps=[
                ("scaler", StandardScaler()),
                (
                    "isolation_forest",
                    IsolationForest(
                        n_estimators=if_cfg.n_estimators,
                        max_samples=if_cfg.max_samples,
                        contamination=if_cfg.contamination,
                        random_state=if_cfg.random_state,
                    ),
                ),
            ]
        )
        sklearn_pipe.fit(x_train)

        # Invert decision_function so higher score = stronger anomaly signal
        cal_scores = -sklearn_pipe.decision_function(x_cal)
        calibrated_threshold = float(np.quantile(cal_scores, 1.0 - fp_target)) + 1e-6
        observed_cal_fpr = round(float(np.mean(cal_scores >= calibrated_threshold)), 4)
        cal_status = (
            "FPR_EXCEEDS_TARGET" if observed_cal_fpr > target_fpr else "CALIBRATED"
        )

        medians = {col: round(float(x_train[col].median()), 4) for col in feature_names}
        mads = {
            col: round(float(np.median(np.abs(x_train[col].to_numpy() - medians[col]))), 4)
            for col in feature_names
        }
        stds = {col: round(float(x_train[col].std(ddof=1) or 0.0), 4) for col in feature_names}

        model_version = (
            f"{self.config.training.model_version_prefix}-{source_upper.lower()}-"
            f"{datetime.now(UTC).strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:4]}"
        )
        artifact_path = (
            self.models_dir / f"{pipeline_name}_{source_upper.lower()}_{model_version}.joblib"
        )
        bundle = {
            "pipeline_name": pipeline_name,
            "source_type": source_upper,
            "execution_provenance": exec_prov,
            "business_data_provenance": biz_prov,
            "model_version": model_version,
            "algorithm": self.algorithm_name,
            "feature_names": feature_names,
            "sklearn_pipeline": sklearn_pipe,
            "threshold": calibrated_threshold,
            "false_positive_target": fp_target,
            "observed_calibration_fpr": observed_cal_fpr,
            "calibration_status": cal_status,
            "training_observation_count": len(normal_train),
            "calibration_observation_count": len(normal_cal),
            "baseline_medians": medians,
            "baseline_mads": mads,
            "baseline_stds": stds,
            "rolling_baseline_window": self.config.features.rolling_baseline_window,
            "trained_at": _utc_now_iso(),
        }
        joblib.dump(bundle, artifact_path)

        record = AnomalyModelRecord(
            model_id=f"mdl-{uuid.uuid4().hex[:10]}",
            pipeline_name=pipeline_name,
            model_version=model_version,
            algorithm=self.algorithm_name,
            training_timestamp=_utc_now_iso(),
            training_source_type=source_upper,
            execution_provenance=exec_prov,
            business_data_provenance=biz_prov,
            training_observation_count=len(normal_train),
            calibration_observation_count=len(normal_cal),
            training_window_start=str(normal_train["observation_timestamp"].iloc[0]),
            training_window_end=str(normal_train["observation_timestamp"].iloc[-1]),
            calibration_window_start=str(normal_cal["observation_timestamp"].iloc[0]),
            calibration_window_end=str(normal_cal["observation_timestamp"].iloc[-1]),
            holdout_window_start=(
                str(holdout_raw["observation_timestamp"].iloc[0])
                if not holdout_raw.empty
                else None
            ),
            holdout_window_end=(
                str(holdout_raw["observation_timestamp"].iloc[-1])
                if not holdout_raw.empty
                else None
            ),
            calibration_threshold=round(calibrated_threshold, 6),
            target_false_positive_rate=target_fpr,
            observed_calibration_fpr=observed_cal_fpr,
            calibration_status=cal_status,
            features=feature_names,
            hyperparameters=if_cfg.model_dump(),
            artifact_path=str(artifact_path),
            status="TRAINED",
            status_message=(
                f"Trained on {len(normal_train)} normal observations and calibrated on "
                f"{len(normal_cal)} normal observations (target FP {target_fpr:.1%}, "
                f"observed cal FPR {observed_cal_fpr:.1%})."
            ),
            is_active=1,
        )
        repository.save_anomaly_model(record)
        return ModelTrainingOutcome(
            pipeline_name=pipeline_name,
            source_type=source_upper,
            status="TRAINED",
            model_record=record,
            artifact_path=artifact_path,
        )

    def load_bundle(
        self,
        pipeline_name: str,
        repository: AnomalyMetadataRepository,
        *,
        source_type: str = "SIMULATED",
    ) -> dict[str, Any] | None:
        """Load the active Joblib model artifact strictly matching ``source_type``."""
        source_upper = source_type.upper()
        meta = repository.get_active_model(
            pipeline_name,
            self.algorithm_name,
            source_type=source_upper,
        )
        if meta is None or not meta.get("artifact_path"):
            return None
        artifact = Path(meta["artifact_path"])
        if not artifact.is_file():
            return None
        bundle = joblib.load(artifact)
        bundle_source = str(bundle.get("source_type", "")).upper()
        if bundle_source != source_upper:
            raise SourceMismatchError(
                f"Model source_type '{bundle_source}' does not match "
                f"scoring source '{source_upper}'."
            )
        return bundle

    def score_observations(
        self,
        pipeline_name: str,
        observations_df: pd.DataFrame,
        repository: AnomalyMetadataRepository,
        *,
        source_type: str = "SIMULATED",
        target_indices: list[int] | None = None,
        bundle_override: dict[str, Any] | None = None,
    ) -> list[IsolationForestScoreResult]:
        """Score observations using a persisted model whose source_type strictly matches."""
        source_upper = source_type.upper()
        if observations_df.empty:
            return []

        if "source_type" in observations_df.columns:
            obs_sources = {
                str(v).upper() for v in observations_df["source_type"].dropna().unique()
            }
            if obs_sources and obs_sources != {source_upper}:
                raise SourceMismatchError(
                    f"Refusing to score observations with source_type={sorted(obs_sources)} "
                    f"using '{source_upper}' pipeline."
                )

        bundle = (
            bundle_override
            if bundle_override is not None
            else self.load_bundle(pipeline_name, repository, source_type=source_upper)
        )
        if bundle is None:
            return []

        bundle_source = str(bundle.get("source_type", "")).upper()
        if bundle_source != source_upper:
            raise SourceMismatchError(
                f"Refusing cross-source scoring: model source='{bundle_source}', "
                f"observations source='{source_upper}'."
            )

        df = observations_df.sort_values("observation_timestamp", kind="mergesort").reset_index(
            drop=True
        )
        feature_names: list[str] = validate_feature_list(bundle["feature_names"])
        sklearn_pipe: Pipeline = bundle["sklearn_pipeline"]
        threshold = float(bundle["threshold"])
        model_version = str(bundle["model_version"])
        medians: dict[str, float] = bundle["baseline_medians"]
        mads: dict[str, float] = bundle["baseline_mads"]
        stds: dict[str, float] = bundle["baseline_stds"]
        baseline_win = int(bundle.get("rolling_baseline_window", 14))

        features_df = engineer_operational_features(
            df,
            feature_names=feature_names,
            baseline_window=baseline_win,
        )
        raw_scores = -sklearn_pipe.decision_function(features_df)

        indices_to_score = (
            set(target_indices) if target_indices is not None else set(range(len(df)))
        )

        results: list[IsolationForestScoreResult] = []
        for idx in range(len(df)):
            if idx not in indices_to_score:
                continue

            obs_id = str(df.iloc[idx]["observation_id"])
            score_val = float(raw_scores[idx])
            is_anom = score_val >= threshold

            feat_row = features_df.iloc[idx]
            signals: list[dict[str, Any]] = []
            observed_map: dict[str, float] = {}
            for col in feature_names:
                val = float(feat_row[col])
                observed_map[col] = round(val, 4)
                med = float(medians.get(col, 0.0))
                mad = float(mads.get(col, 0.0))
                std = float(stds.get(col, 0.0))
                scale = max(1.4826 * mad, std, 0.1)
                dev_z = abs(val - med) / scale
                pct_diff = (
                    ((val - med) / abs(med)) * 100.0
                    if abs(med) > 1e-6
                    else (val * 100.0 if val != 0 else 0.0)
                )
                signals.append(
                    {
                        "metric": col,
                        "observed": round(val, 4),
                        "baseline_median": round(med, 4),
                        "robust_z": round(dev_z, 4),
                        "pct_diff": round(pct_diff, 2),
                    }
                )

            signals.sort(key=lambda s: s["robust_z"], reverse=True)
            top_signals = signals[:3]
            anomaly_type = (
                _infer_if_anomaly_type(top_signals[0]) if is_anom else "NORMAL"
            )

            results.append(
                IsolationForestScoreResult(
                    observation_id=obs_id,
                    pipeline_name=pipeline_name,
                    source_type=source_upper,
                    model_version=model_version,
                    anomaly_score=round(score_val, 6),
                    threshold=round(threshold, 6),
                    is_anomaly=is_anom,
                    anomaly_type=anomaly_type,
                    top_signals=top_signals,
                    observed_metrics=observed_map,
                    baseline_metrics=medians,
                )
            )
        return results
