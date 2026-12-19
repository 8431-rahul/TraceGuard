# TraceGuard Phase 2.2 — Detection Governance, False Positive Controls & Data Provenance

Phase 2.2 adds configurable **detector operational governance**, **calibration false-positive governance**, and a **two-axis data provenance model** on top of TraceGuard Phases 1, 2, and 2.1 without altering Phase 1 quality gates or deleting historical operational records.

---

## 1. Detector Operational Statuses

Every `(pipeline_name, detector_name)` pair is governed through `governance.policies` in `config/anomaly_detection.yaml`:

| Status | Scoring Behavior | Persistence (`anomaly_scores`) | Incident Creation (`incidents`) | Intended Use |
| :--- | :--- | :--- | :--- | :--- |
| `ACTIVE` | Scores observations normally | Persisted (`detector_operational_status = ACTIVE`) | Creates deduplicated `LIVE` incidents (subject to source isolation and minimum incident severity) | Well-calibrated detectors meeting operational governance standards |
| `ADVISORY_ONLY` | Scores observations normally | Persisted (`detector_operational_status = ADVISORY_ONLY`, `incident_id = NULL`) | **Never** creates incidents or triggers automated recovery | Detectors under experimentation or exceeding false-positive governance targets |
| `DISABLED` | Skipped prior to scoring | **No** new score records written | **Never** creates incidents | Decommissioned or noisy detectors disabled without code edits |

### Initial Policy Configuration

| Pipeline / Stream | Detector | Operational Status | Rationale |
| :--- | :--- | :--- | :--- |
| `customers_ingestion` | `isolation_forest` | `ACTIVE` | Controlled holdout FPR (`0.048`, Prec `0.786`, Recall `1.000`) |
| `customers_ingestion` | `statistical_robust_z` | `ADVISORY_ONLY` | Holdout FPR (`0.097`) exceeds `0.050` governance target |
| `orders_ingestion` | `isolation_forest` | `ACTIVE` | Controlled holdout FPR (`0.032`, Prec `0.778`, Recall `0.636`) |
| `orders_ingestion` | `statistical_robust_z` | `ACTIVE` | Holdout FPR (`0.032`, Prec `0.846`, Recall `1.000`); calibration FPR (`0.096`) triggers governance warning for review |
| `daily_revenue_mart` | `isolation_forest` | `ACTIVE` | Zero holdout FP (`0.000`, Prec `1.000`, Recall `0.636`) |
| `daily_revenue_mart` | `statistical_robust_z` | `ADVISORY_ONLY` | High FPR (`0.343` cal / `0.306` holdout, Prec `0.367`) on low-cardinality Gold row counts |
| `daily_revenue_mart` (business) | `business_metrics_robust_z` | `ACTIVE` | Strong holdout balance (`0.031` FPR, Prec `0.818`, Recall `1.000`, F1 `0.900`) |

Detectors are never auto-promoted or auto-enabled from attractive synthetic benchmark scores.

---

## 2. Calibration Governance

Calibration metrics are measured strictly on the chronological **normal calibration slice** (`20%` = `73` observations in the default `365`-day `60/20/20` split), **never** tuned using holdout test labels:

- **Target FP Rate** (`governance.target_false_positive_rate`): `0.05` (5%).
- **Observed Calibration FPR** (`observed_calibration_fpr`): False-positive rate measured on normal calibration observations.
- **Holdout FPR** (`false_positive_rate`): Observed false-positive rate on normal holdout observations (`73` holdout rows).
- **Calibration Statuses**:
  - `CALIBRATED`: Calibration sample count meets `min_calibration_observations` (`30`) and `observed_calibration_fpr <= target_false_positive_rate`.
  - `FPR_EXCEEDS_TARGET`: Calibration sample count meets minimum, but `observed_calibration_fpr > target_false_positive_rate`.
  - `INSUFFICIENT_CALIBRATION`: Fewer than `min_calibration_observations` calibration samples available.
  - `RULE_BASELINE`: Assigned to `phase1_rule_baseline` deterministic threshold rules (not statistically fitted).

### Observed Calibration & Holdout Governance Summary (`365`-day synthetic split)

Note why `isolation_forest` reports `Cal FPR = 0.055`: `4 / 73 = 0.0548`, which slightly exceeds `0.050` solely due to discrete empirical quantile rounding on 73 calibration points. Rather than hiding this discrete exceedance, the Streamlit **Machine Learning Intelligence** dashboard explicitly surfaces a `Governance Alert` banner whenever any `ACTIVE` detector reports `observed_calibration_fpr > target_false_positive_rate` or `INSUFFICIENT_CALIBRATION`.

| Pipeline | Detector | Gov Status | Cal Status | Target FP | Cal FPR | Holdout FPR | Prec | Recall | F1 |
| :--- | :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `customers_ingestion` | `isolation_forest` | `ACTIVE` | `FPR_EXCEEDS_TARGET` | `0.050` | `0.055` | `0.048` | `0.786` | `1.000` | `0.880` |
| `customers_ingestion` | `statistical_robust_z` | `ADVISORY_ONLY` | `CALIBRATED` | `0.050` | `0.027` | `0.097` | `0.647` | `1.000` | `0.786` |
| `orders_ingestion` | `isolation_forest` | `ACTIVE` | `FPR_EXCEEDS_TARGET` | `0.050` | `0.055` | `0.032` | `0.778` | `0.636` | `0.700` |
| `orders_ingestion` | `statistical_robust_z` | `ACTIVE` | `FPR_EXCEEDS_TARGET` | `0.050` | `0.096` | `0.032` | `0.846` | `1.000` | `0.917` |
| `daily_revenue_mart` | `isolation_forest` | `ACTIVE` | `FPR_EXCEEDS_TARGET` | `0.050` | `0.055` | `0.000` | `1.000` | `0.636` | `0.778` |
| `daily_revenue_mart` | `statistical_robust_z` | `ADVISORY_ONLY` | `FPR_EXCEEDS_TARGET` | `0.050` | `0.343` | `0.306` | `0.367` | `1.000` | `0.537` |
| `daily_revenue_mart (business)` | `business_metrics_robust_z` | `ACTIVE` | `FPR_EXCEEDS_TARGET` | `0.050` | `0.082` | `0.031` | `0.818` | `1.000` | `0.900` |

---

## 3. Two-Axis Data Provenance Model

A single `source_type` (`SIMULATED` / `LIVE`) previously mixed *where telemetry came from* with *what business dataset was processed*. Phase 2.2 separates these into two explicit columns across `telemetry_observations`, `anomaly_models`, `anomaly_scores`, `anomaly_evaluations`, and incident `evidence_json`:

### Axis A — Execution Observation Provenance (`execution_provenance`)

- `SIMULATED_TELEMETRY`: Synthetically generated pipeline/business telemetry for calibration and benchmarking (`SIMULATED BENCHMARK`).
- `OBSERVED_LOCAL_EXECUTION`: Genuine timing/quality metrics recorded when executing Phase 1 pipelines locally (`OBSERVED LOCAL EXECUTION`).
- `PRODUCTION_EXECUTION`: Reserved for actual deployed production orchestrators.

### Axis B — Business Data Provenance (`business_data_provenance`)

- `SYNTHETIC_DEMO`: Synthetic customer/order datasets generated by TraceGuard's Faker generator (`SYNTHETIC BUSINESS DATA`).
- `PUBLIC_DATA`: Open/public external datasets (`PUBLIC DATA`).
- `PRODUCTION_DATA`: Real customer/order business data (`PRODUCTION DATA`).

### Safeguards & Backward-Compatible Migrations

- `ProvenanceConfig`, `build_live_pipeline_observation`, and `extract_live_business_observations` reject combining `OBSERVED_LOCAL_EXECUTION` with `PRODUCTION_DATA`, preventing local synthetic runs from ever being auto-labeled as production data.
- `source_type` (`SIMULATED` / `LIVE`) remains intact for Phase 2.1 baseline isolation (`SourceMismatchError`, `INSUFFICIENT_LIVE_BASELINE`).
- `initialize_database()` executes safe `ALTER TABLE ... ADD COLUMN` migrations and runs post-migration indexes afterward so legacy Phase 1/2/2.1 SQLite records are preserved and backfilled (`LIVE` -> `OBSERVED_LOCAL_EXECUTION`, default business provenance `SYNTHETIC_DEMO`).

---

## 4. Limitations of Synthetic Evaluation

- **Synthetic Holdout Bias**: The 365-day simulation captures realistic weekday/weekend seasonality, subtle degradations, and schema/quality shifts modeled by TraceGuard's telemetry generator. Real production incidents involve failure modes and seasonality regimes not represented in synthetic data.
- **Sample Size Effects**: With `73` calibration and `73` holdout points per pipeline, single false-positive flips change FPR estimates by ~`1.37%`. Longer observation histories tighten quantile estimates.
- **No Automated Remediation**: Governance demotes noisy detectors to `ADVISORY_ONLY`; automated root-cause analysis and replay/recovery belong to Phases 4 and 5.
