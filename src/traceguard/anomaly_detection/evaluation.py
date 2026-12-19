"""Chronological holdout evaluation comparing ML, statistical, and rule baselines."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import numpy as np
import pandas as pd
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)

from traceguard.anomaly_detection.business_metrics import BusinessMetricsDetector
from traceguard.anomaly_detection.isolation_forest import IsolationForestEngine
from traceguard.anomaly_detection.statistical import StatisticalDetector
from traceguard.anomaly_detection.telemetry_generator import split_chronological_three_way
from traceguard.config.loader import TraceGuardConfig
from traceguard.metadata.ml_repository import (
    AnomalyEvaluationRecord,
    AnomalyMetadataRepository,
)


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _compute_metrics_record(
    *,
    pipeline_name: str,
    detector_name: str,
    model_version: str,
    dataset_type: str,
    train_period: str,
    test_period: str,
    training_obs_count: int,
    calibration_obs_count: int,
    target_fpr: float,
    observed_calibration_fpr: float | None,
    calibration_status: str,
    operational_status: str,
    y_true: np.ndarray,
    y_pred: np.ndarray,
    y_scores: np.ndarray | None,
    extra_notes: str = "",
) -> AnomalyEvaluationRecord:
    total = int(len(y_true))
    positives = int(np.sum(y_true == 1))
    normals = int(np.sum(y_true == 0))

    cm = confusion_matrix(y_true, y_pred, labels=[0, 1])
    tn, fp, fn, tp = (int(cm[0, 0]), int(cm[0, 1]), int(cm[1, 0]), int(cm[1, 1]))

    prec = round(float(precision_score(y_true, y_pred, zero_division=0)), 4)
    rec = round(float(recall_score(y_true, y_pred, zero_division=0)), 4)
    f1 = round(float(f1_score(y_true, y_pred, zero_division=0)), 4)
    fpr = round(float(fp / (fp + tn)), 4) if (fp + tn) > 0 else 0.0

    has_both_classes = len(np.unique(y_true)) == 2
    roc_auc: float | None = None
    pr_auc: float | None = None
    notes_parts = [extra_notes] if extra_notes else []

    if positives < 5:
        notes_parts.append(
            f"Small positive sample (n={positives}); precision/recall estimates have high variance."
        )

    if not has_both_classes:
        notes_parts.append(
            "Single class in holdout labels; ROC-AUC and PR-AUC are undefined."
        )
    elif y_scores is not None:
        try:
            roc_auc = round(float(roc_auc_score(y_true, y_scores)), 4)
            pr_auc = round(float(average_precision_score(y_true, y_scores)), 4)
        except ValueError as exc:
            notes_parts.append(f"AUC unavailable: {exc}")

    notes_parts.append(
        "Evaluated on synthetic chronological holdout data (not production accuracy)."
    )

    return AnomalyEvaluationRecord(
        evaluation_id=f"eval-{uuid.uuid4().hex[:10]}",
        pipeline_name=pipeline_name,
        detector_name=detector_name,
        model_version=model_version,
        dataset_type=dataset_type,
        train_period=train_period,
        test_period=test_period,
        training_observation_count=training_obs_count,
        calibration_observation_count=calibration_obs_count,
        total_test_observations=total,
        positive_count=positives,
        normal_count=normals,
        true_positives=tp,
        true_negatives=tn,
        false_positives=fp,
        false_negatives=fn,
        precision_score=prec,
        recall_score=rec,
        f1_score=f1,
        false_positive_rate=fpr,
        target_false_positive_rate=target_fpr,
        observed_calibration_fpr=observed_calibration_fpr,
        calibration_status=calibration_status,
        detector_operational_status=operational_status,
        execution_provenance="SIMULATED_TELEMETRY",
        business_data_provenance="SYNTHETIC_DEMO",
        roc_auc=roc_auc,
        pr_auc=pr_auc,
        confusion_matrix=[[tn, fp], [fn, tp]],
        notes=" ".join(p for p in notes_parts if p),
        evaluated_at=_utc_now_iso(),
    )


def _evaluate_phase1_rules(
    holdout_df: pd.DataFrame,
    pipeline_name: str,
    config: TraceGuardConfig,
) -> tuple[np.ndarray, np.ndarray]:
    """Evaluate equivalent Phase 1 static quality thresholds on holdout observations."""
    p_cfg = config.pipelines_config.pipelines.get(pipeline_name)
    dataset_name = p_cfg.dataset_name if p_cfg else ""
    rules = config.quality_config.datasets.get(dataset_name)

    preds: list[int] = []
    scores: list[float] = []

    for _, row in holdout_df.iterrows():
        triggered = False
        severity_score = 0.0
        null_pct = float(row.get("null_percentage") or 0.0)
        dup_pct = float(row.get("duplicate_percentage") or 0.0)
        rec_read = int(row.get("records_read") or 0)
        schema_ind = int(row.get("schema_change_indicator") or 0)
        q_fails = int(row.get("quality_failure_count") or 0)

        if rules is not None:
            if null_pct > rules.null_thresholds.fail_pct:
                triggered = True
                ratio = null_pct / max(rules.null_thresholds.fail_pct, 0.1)
                severity_score = max(severity_score, ratio)
            if dup_pct > rules.duplicate_thresholds.fail_pct:
                triggered = True
                severity_score = max(
                    severity_score, dup_pct / max(rules.duplicate_thresholds.fail_pct, 0.1)
                )
            if rec_read < rules.record_count.fail_min:
                triggered = True
                severity_score = max(severity_score, 1.5)
        if schema_ind > 0 or q_fails > 0:
            triggered = True
            severity_score = max(severity_score, 1.5)

        preds.append(1 if triggered else 0)
        scores.append(severity_score)

    return np.array(preds, dtype=int), np.array(scores, dtype=float)


class AnomalyEvaluationService:
    """Runs chronological holdout benchmarks across ML, statistical, and rule detectors."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.anomaly_cfg = config.anomaly_config
        self.repo = AnomalyMetadataRepository(config.storage.metadata_db)
        self.if_engine = IsolationForestEngine(self.anomaly_cfg, config.storage.models_dir)
        self.stat_detector = StatisticalDetector(self.anomaly_cfg.statistical_detector)
        self.biz_detector = BusinessMetricsDetector(self.anomaly_cfg.business_metrics_detector)

    def evaluate_all(self) -> list[AnomalyEvaluationRecord]:
        """Evaluate trained ML, statistical, business, and Phase 1 rule detectors."""
        evaluations: list[AnomalyEvaluationRecord] = []
        sim_cfg = self.anomaly_cfg.simulation

        for pipeline_name in self.config.pipelines_config.pipelines:
            rows = self.repo.list_telemetry_observations(
                observation_kind="PIPELINE",
                pipeline_name=pipeline_name,
                source_type="SIMULATED",
                ascending=True,
                limit=5000,
            )
            if not rows:
                continue

            df = (
                pd.DataFrame(rows)
                .sort_values("observation_timestamp", kind="mergesort")
                .reset_index(drop=True)
            )
            train_df, cal_df, holdout_df = split_chronological_three_way(
                df,
                train_ratio=sim_cfg.train_ratio,
                calibration_ratio=sim_cfg.calibration_ratio,
            )
            if train_df.empty or holdout_df.empty:
                continue

            holdout_start = len(train_df) + len(cal_df)
            eval_indices = list(range(holdout_start, len(df)))
            train_period = (
                f"{train_df['observation_date'].iloc[0]}..{train_df['observation_date'].iloc[-1]}"
            )
            test_period = (
                f"{holdout_df['observation_date'].iloc[0]}.."
                f"{holdout_df['observation_date'].iloc[-1]}"
            )
            y_true = (
                pd.to_numeric(holdout_df["anomaly_label"], errors="coerce")
                .fillna(0)
                .astype(int)
                .to_numpy()
            )
            n_train = int((train_df["anomaly_label"].fillna(0) == 0).sum())
            n_cal = int((cal_df["anomaly_label"].fillna(0) == 0).sum())
            target_fpr = self.anomaly_cfg.governance.target_false_positive_rate
            min_cal_req = self.anomaly_cfg.training.min_calibration_observations
            cal_indices = list(range(len(train_df), len(train_df) + len(cal_df)))

            # 1. Isolation Forest evaluation (strictly SIMULATED source model)
            if_results = self.if_engine.score_observations(
                pipeline_name,
                df,
                self.repo,
                source_type="SIMULATED",
                target_indices=eval_indices,
            )
            if if_results:
                if_model_meta = self.repo.get_active_model(
                    pipeline_name, "isolation_forest", source_type="SIMULATED"
                )
                obs_cal_fpr = (
                    if_model_meta.get("observed_calibration_fpr")
                    if if_model_meta is not None
                    else None
                )
                cal_status = (
                    str(if_model_meta.get("calibration_status", "CALIBRATED"))
                    if if_model_meta is not None
                    else "INSUFFICIENT_CALIBRATION"
                )
                y_pred_if = np.array([1 if r.is_anomaly else 0 for r in if_results], dtype=int)
                y_score_if = np.array([r.anomaly_score for r in if_results], dtype=float)
                evaluations.append(
                    _compute_metrics_record(
                        pipeline_name=pipeline_name,
                        detector_name="isolation_forest",
                        model_version=if_results[0].model_version,
                        dataset_type="SIMULATED_HOLDOUT",
                        train_period=train_period,
                        test_period=test_period,
                        training_obs_count=n_train,
                        calibration_obs_count=n_cal,
                        target_fpr=target_fpr,
                        observed_calibration_fpr=obs_cal_fpr,
                        calibration_status=cal_status,
                        operational_status=self.anomaly_cfg.detector_status(
                            pipeline_name, "isolation_forest"
                        ).value,
                        y_true=y_true,
                        y_pred=y_pred_if,
                        y_scores=y_score_if,
                    )
                )

            # 2. Statistical detector evaluation (measure calibration FPR on normal cal window)
            stat_cal_res = self.stat_detector.score_dataframe(
                df,
                pipeline_name=pipeline_name,
                target_indices=cal_indices,
            )
            stat_cal_fpr = (
                round(sum(1 for r in stat_cal_res if r.is_anomaly) / len(stat_cal_res), 4)
                if stat_cal_res
                else None
            )
            if len(cal_df) < min_cal_req or stat_cal_fpr is None:
                stat_cal_status = "INSUFFICIENT_CALIBRATION"
            elif stat_cal_fpr > target_fpr:
                stat_cal_status = "FPR_EXCEEDS_TARGET"
            else:
                stat_cal_status = "CALIBRATED"

            stat_results = self.stat_detector.score_dataframe(
                df,
                pipeline_name=pipeline_name,
                target_indices=eval_indices,
            )
            if stat_results:
                y_pred_stat = np.array([1 if r.is_anomaly else 0 for r in stat_results], dtype=int)
                y_score_stat = np.array([r.anomaly_score for r in stat_results], dtype=float)
                evaluations.append(
                    _compute_metrics_record(
                        pipeline_name=pipeline_name,
                        detector_name=self.stat_detector.detector_name,
                        model_version=self.stat_detector.version,
                        dataset_type="SIMULATED_HOLDOUT",
                        train_period=train_period,
                        test_period=test_period,
                        training_obs_count=n_train,
                        calibration_obs_count=n_cal,
                        target_fpr=target_fpr,
                        observed_calibration_fpr=stat_cal_fpr,
                        calibration_status=stat_cal_status,
                        operational_status=self.anomaly_cfg.detector_status(
                            pipeline_name, self.stat_detector.detector_name
                        ).value,
                        y_true=y_true,
                        y_pred=y_pred_stat,
                        y_scores=y_score_stat,
                    )
                )

            # 3. Phase 1 rule-based baseline comparison
            y_pred_rule, y_score_rule = _evaluate_phase1_rules(
                holdout_df, pipeline_name, self.config
            )
            evaluations.append(
                _compute_metrics_record(
                    pipeline_name=pipeline_name,
                    detector_name="phase1_rule_baseline",
                    model_version="rules-v1",
                    dataset_type="SIMULATED_HOLDOUT",
                    train_period=train_period,
                    test_period=test_period,
                    training_obs_count=0,
                    calibration_obs_count=0,
                    target_fpr=target_fpr,
                    observed_calibration_fpr=None,
                    calibration_status="RULE_BASELINE",
                    operational_status="ACTIVE",
                    y_true=y_true,
                    y_pred=y_pred_rule,
                    y_scores=y_score_rule,
                    extra_notes="Equivalent Phase 1 static YAML quality threshold rules.",
                )
            )

        # 4. Business metrics detector evaluation
        biz_rows = self.repo.list_telemetry_observations(
            observation_kind="BUSINESS",
            source_type="SIMULATED",
            ascending=True,
            limit=5000,
        )
        if biz_rows:
            biz_df = (
                pd.DataFrame(biz_rows)
                .sort_values("observation_date", kind="mergesort")
                .reset_index(drop=True)
            )
            train_b, cal_b, holdout_b = split_chronological_three_way(
                biz_df,
                train_ratio=sim_cfg.train_ratio,
                calibration_ratio=sim_cfg.calibration_ratio,
                sort_col="observation_date",
            )
            if not train_b.empty and not holdout_b.empty:
                target_fpr = self.anomaly_cfg.governance.target_false_positive_rate
                min_cal_req = self.anomaly_cfg.training.min_calibration_observations
                cal_b_indices = list(range(len(train_b), len(train_b) + len(cal_b)))
                biz_cal_res = self.biz_detector.score_dataframe(
                    biz_df, target_indices=cal_b_indices
                )
                biz_cal_fpr = (
                    round(sum(1 for r in biz_cal_res if r.is_anomaly) / len(biz_cal_res), 4)
                    if biz_cal_res
                    else None
                )
                if len(cal_b) < min_cal_req or biz_cal_fpr is None:
                    biz_cal_status = "INSUFFICIENT_CALIBRATION"
                elif biz_cal_fpr > target_fpr:
                    biz_cal_status = "FPR_EXCEEDS_TARGET"
                else:
                    biz_cal_status = "CALIBRATED"

                holdout_start = len(train_b) + len(cal_b)
                eval_indices = list(range(holdout_start, len(biz_df)))
                y_true_biz = (
                    pd.to_numeric(holdout_b["anomaly_label"], errors="coerce")
                    .fillna(0)
                    .astype(int)
                    .to_numpy()
                )
                biz_results = self.biz_detector.score_dataframe(
                    biz_df,
                    target_indices=eval_indices,
                )
                y_pred_biz = np.array([1 if r.is_anomaly else 0 for r in biz_results], dtype=int)
                y_score_biz = np.array([r.anomaly_score for r in biz_results], dtype=float)
                end_train_date = (
                    cal_b["observation_date"].iloc[-1]
                    if not cal_b.empty
                    else train_b["observation_date"].iloc[-1]
                )
                evaluations.append(
                    _compute_metrics_record(
                        pipeline_name="daily_revenue_mart (business)",
                        detector_name=self.biz_detector.detector_name,
                        model_version=self.biz_detector.version,
                        dataset_type="SIMULATED_HOLDOUT",
                        train_period=f"{train_b['observation_date'].iloc[0]}..{end_train_date}",
                        test_period=(
                            f"{holdout_b['observation_date'].iloc[0]}.."
                            f"{holdout_b['observation_date'].iloc[-1]}"
                        ),
                        training_obs_count=len(train_b),
                        calibration_obs_count=len(cal_b),
                        target_fpr=target_fpr,
                        observed_calibration_fpr=biz_cal_fpr,
                        calibration_status=biz_cal_status,
                        operational_status=self.anomaly_cfg.detector_status(
                            "daily_revenue_mart", self.biz_detector.detector_name
                        ).value,
                        y_true=y_true_biz,
                        y_pred=y_pred_biz,
                        y_scores=y_score_biz,
                    )
                )

        if evaluations:
            self.repo.save_anomaly_evaluations(evaluations)
        return evaluations


def summarize_evaluations_markdown(evaluations: list[dict[str, Any]]) -> str:
    """Format persisted or fresh evaluation results as a readable Markdown report."""
    if not evaluations:
        return "No model evaluations available. Run `traceguard ml evaluate` first."

    lines = [
        "# TraceGuard Phase 2.2 — Anomaly Detection & Governance Evaluation Report",
        "",
        "Dataset: **Synthetic Chronological Holdout** "
        "(simulated benchmark; not production accuracy)",
        "",
        "| Pipeline | Detector | Gov Status | Cal Status | Target FP | Cal FPR | Holdout FPR | "
        "Cal Obs | Holdout Obs | Prec | Recall | F1 | ROC-AUC |",
        "| :--- | :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | "
        "---: | ---: | ---: |",
    ]
    for ev in evaluations:
        roc = f"{ev['roc_auc']:.3f}" if ev.get("roc_auc") is not None else "n/a"
        prec = f"{ev['precision_score']:.3f}" if ev.get("precision_score") is not None else "n/a"
        rec = f"{ev['recall_score']:.3f}" if ev.get("recall_score") is not None else "n/a"
        f1 = f"{ev['f1_score']:.3f}" if ev.get("f1_score") is not None else "n/a"
        fpr = (
            f"{ev['false_positive_rate']:.3f}"
            if ev.get("false_positive_rate") is not None
            else "n/a"
        )
        t_fpr = (
            f"{ev['target_false_positive_rate']:.3f}"
            if ev.get("target_false_positive_rate") is not None
            else "n/a"
        )
        c_fpr = (
            f"{ev['observed_calibration_fpr']:.3f}"
            if ev.get("observed_calibration_fpr") is not None
            else "n/a"
        )
        lines.append(
            f"| {ev['pipeline_name']} | {ev['detector_name']} | "
            f"{ev.get('detector_operational_status', 'ACTIVE')} | "
            f"{ev.get('calibration_status', 'CALIBRATED')} | {t_fpr} | {c_fpr} | {fpr} | "
            f"{ev.get('calibration_observation_count', 0)} | {ev['total_test_observations']} | "
            f"{prec} | {rec} | {f1} | {roc} |"
        )
    return "\n".join(lines)
