# TraceGuard Phase 2 — Machine Learning & Statistical Anomaly Detection Architecture

## 1. Overview & Motivation

Phase 1 catches deterministic data contract violations (missing columns, null thresholds, duplicate thresholds, minimum row counts). However, silent operational regressions and business shifts often pass static checks: for example, an ingestion job that normally processes 30,000 rows in 1.2s suddenly receives 18,000 rows in 1.1s without tripping hard failure thresholds.

Phase 2 adds **two strictly separated anomaly detection planes**:
1. **Operational Pipeline Anomaly Detection**: Per-pipeline Isolation Forest models + rolling robust statistical baselines (median/MAD Z-score).
2. **Business Metric Anomaly Detection**: Dedicated rolling robust statistical baselines over daily Gold revenue, order volume, average order value (AOV), and failed order counts.

Operational metrics and business revenue metrics are never merged into a single model.

---

## 2. End-to-End Data Flow

```text
Simulated History Generator (365 days)       Live Executions (Phase 1 pipeline_runs + Gold Parquet)
                |                                               |
                v                                               v
  telemetry_observations (source_type='SIMULATED')   telemetry_observations (source_type='LIVE')
                |                                               |
                |  [STRICT SOURCE ISOLATION — NEVER MIXED]      |
                v                                               v
Chronological 3-Way Split (60 / 20 / 20)             Live Baseline Gate (>= 30 obs)
  - Train (60%): normal-only IsolationForest fit       - < 30 obs -> INSUFFICIENT_LIVE_BASELINE
  - Cal (20%): normal-only 5% FP threshold             - >= 30 obs -> LIVE models + weekday stats
  - Holdout (20%): subtle & moderate anomalies         - Business Gold: UTC complete-day gate
  - Artifacts -> models/anomaly_detection/             - Deduplicated LIVE incidents -> incidents
```

---

## 3. Historical Telemetry Generation & Data Isolation

- **Module**: `src/traceguard/anomaly_detection/telemetry_generator.py`
- Generates 365 days (configurable) of deterministic observations for `customers_ingestion`, `orders_ingestion`, `daily_revenue_mart`, and `BUSINESS` metrics (`total_orders`, `total_revenue`, `average_order_value`, `failed_orders`, `revenue_change_percentage`, `order_volume_change_percentage`).
- **Strict Isolation**:
  - `SIMULATED` rows and models are strictly isolated from `LIVE` observations and models (`SourceMismatchError` prevents cross-source scoring).
  - Phase 1's `pipeline_runs`, `data/raw/`, `data/silver/`, and `data/gold/` are never overwritten by simulated history.
  - Regenerating simulated history clears only `source_type = 'SIMULATED'` rows and preserves `LIVE` telemetry.

---

## 4. Leak-Free Feature Engineering

- **Module**: `src/traceguard/anomaly_detection/features.py`
- Converts operational telemetry into 12 finite numeric features:
  - `log_records_read`, `log_records_written`, `log_execution_duration`, `log_invalid_records`
  - `null_percentage`, `duplicate_percentage`, `records_per_second`, `output_input_ratio`
  - `quality_failure_count`, `schema_change_indicator`
  - `records_read_change_percentage`, `execution_duration_change_percentage` (computed via `series.shift(1).rolling(window, min_periods=1).median()` so only past observations are referenced).
- `validate_feature_list()` explicitly rejects `anomaly_label`, `scenario_name`, `source_type`, and identifier/timestamp columns.
- Handles `NaN`, `inf/-inf`, zero-record executions, and zero-duration divisions cleanly.

---

## 5. Why Normal-Only Training and Chronological Testing Are Necessary

1. **Normal-Only Training (`anomaly_label == 0`)**:
   - In production data platforms, novel faults occur unpredictably and labeled failures are sparse or non-representative. Training `IsolationForest` exclusively on normal historical runs teaches the model the manifold of healthy pipeline behaviour without memorizing synthetic fault signatures.
   - Threshold calibration (`calibration_quantile`) uses normal-only calibration scores inside the training window—never test labels.
2. **Chronological Train / Calibration / Holdout Separation (60% / 20% / 20%)**:
   - Random shuffling leaks future seasonal drift into training folds and inflates metrics. TraceGuard splits observations strictly by timestamp into non-overlapping Training (60% normal baseline), Calibration (20% normal baseline, minimum 30 observations), and Holdout (20% evaluation) windows, enforcing `INSUFFICIENT_DATA` safeguards when counts fall short. See [phase2_1_reliability.md](phase2_1_reliability.md) for full Phase 2.1 calibration and UTC complete-day details.

---

## 6. Model Persistence & Metadata Extensions

- **Joblib Artifacts**: Saved outside SQLite in `models/anomaly_detection/<pipeline>_<version>.joblib` (gitignored), bundling the `StandardScaler + IsolationForest` pipeline, feature list, calibrated threshold, and training feature medians/MADs for fast inference without retraining on dashboard refreshes.
- **SQLite Extensions (`src/traceguard/metadata/database.py`)**:
  - `telemetry_observations`: Unified `SIMULATED` and `LIVE` operational/business telemetry.
  - `anomaly_models`: Model versions, training timestamps, normal observation counts, feature lists, hyperparameters, calibration thresholds, and `TRAINED` / `INSUFFICIENT_DATA` status.
  - `anomaly_scores`: Per-observation scores, thresholds, severity (`LOW`, `MEDIUM`, `HIGH`, `CRITICAL`), top-3 contributing signals, observed vs baseline metrics, explanations, and optional `incident_id`.
  - `anomaly_evaluations`: Chronological holdout benchmark metrics (`TP`, `TN`, `FP`, `FN`, `Precision`, `Recall`, `F1`, `ROC-AUC`, `PR-AUC`, confusion matrix).
  - `anomaly_configurations`: Active detector threshold configuration snapshots.

---

## 7. Anomaly Scoring, Evaluation & Incident Integration

- **Scoring (`scoring.py`)**: Normalizes score excess over threshold to assign `LOW`, `MEDIUM`, `HIGH`, or `CRITICAL` severity, extracts the top 3 most unusual signals compared to historical medians/MADs, and attaches non-causal explanations plus investigation steps.
- **Evaluation (`evaluation.py`)**: Benchmarks `isolation_forest`, `statistical_robust_z`, `phase1_rule_baseline`, and `business_metrics_robust_z` on the chronological `SIMULATED_HOLDOUT` split. Single-class edge cases and synthetic benchmark limitations are explicitly reported.
- **Incident Integration**: When `LIVE` detections meet `incident_min_severity`, TraceGuard creates or links an `OPEN` incident in `incidents` using the real `run_id` while deduplicating on `(observation_id, model_version)` so repeated scoring never creates duplicate incidents. ML detections supplement—and never replace or auto-mutate—Phase 1 quality checks.

---

## 8. Dashboard Integration

Section **F. Machine Learning Intelligence** extends the Streamlit Control Center (`src/traceguard/dashboard/app.py`) with:
- **A. Source Separation & Live Readiness** (`SIMULATED` vs `LIVE` models and `INSUFFICIENT_LIVE_BASELINE` gate)
- **B. Model Calibration** (training & calibration sample counts, thresholds, versions, source types)
- **C. Business Data Completeness (UTC)** (complete vs excluded partial days and reasons)
- **D. Anomaly Overview & Monitoring** (Simulated vs Live trends, observed vs expected values, deviation %, 3-part investigation)
- **E. Model Evaluation** (synthetic chronological holdout Precision, Recall, F1, FPR, ROC-AUC, and confusion matrices)
