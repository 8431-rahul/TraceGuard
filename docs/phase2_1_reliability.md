# TraceGuard Phase 2.1 — ML Reliability, Calibration & False Positive Reduction

## 1. Previous Phase 2 Limitations Identified

Phase 2 introduced Isolation Forest, statistical Z-score, and business metric detectors, but evaluation uncovered five reliability gaps:

1. **Simulated-vs-Live Baseline Mixing**: `AnomalyScoringService` supplemented scarce live runs with simulated history (`~1.15s` simulated order ingestion vs `~0.36s–0.80s` real local execution), generating false `THROUGHPUT_ANOMALY` alerts on healthy live runs.
2. **Small Calibration Window**: Using 120 days with a 25% calibration tail yielded only ~19 normal calibration points, making a `0.02` quantile unstable and overly conservative (`0.250` recall on `orders_ingestion` and `daily_revenue_mart`).
3. **Partial-Day Business False Positives**: `compute_daily_revenue_mart_duckdb` cast `order_timestamp` using the host's local timezone instead of UTC, shifting late-evening UTC orders into `2026-12-12` with only ~243 orders, while `generate_orders_dataframe` started at `23:59:59Z` of the start day. Without completeness checks, partial boundary days triggered false `ORDER_VOLUME_ANOMALY` alerts.
4. **Business Detector Precision (`0.429`)**: Percentage-change metrics centered near `0%` (`revenue_change_percentage`, `order_volume_change_percentage`) lacked an additive percentage-point floor and weekday-aware comparisons, causing normal day-to-day swings to exceed MAD thresholds.
5. **Lack of Explicit Live Readiness**: Live scoring had no minimum live-observation gate (`INSUFFICIENT_LIVE_BASELINE`).

---

## 2. Source-Specific Baselines (`SIMULATED` vs `LIVE`)

- `anomaly_models`, `.joblib` artifacts, and `IsolationForestEngine.score_observations()` enforce strict `source_type` matching (`SourceMismatchError` on cross-source calls).
- `SIMULATED` models train, calibrate, and evaluate exclusively on `SIMULATED` telemetry and never create incidents in Phase 1's `incidents` table.
- `LIVE` scoring uses strictly `LIVE` observations (`pipeline_runs` and complete UTC Gold days) and enforces `minimum_live_baseline_observations: 30` (configurable in `config/anomaly_detection.yaml`). When `< 30` live observations exist, `detect --source live` returns `INSUFFICIENT_LIVE_BASELINE` without producing false anomalies.

---

## 3. Chronological 3-Way Data Splitting (365 Days)

The default simulation spans **365 days** (`1,095` operational rows across 3 pipelines + `365` business rows) divided into three non-overlapping chronological windows:

| Window | Share | Days | Contents |
| :--- | ---: | ---: | :--- |
| Training Baseline | 60% | 219 | Normal baseline behaviour only (`anomaly_label = 0`), weekday/weekend patterns, growth, benign jitter |
| Calibration Baseline | 20% | 73 | Normal baseline behaviour only (`anomaly_label = 0`), used solely to calibrate the 5% FP threshold |
| Holdout Evaluation | 20% | 73 | Normal days + subtle/moderate labeled anomalies (`15–28%` volume drops, `2.1–3.4x` latency, `2.2–5.8%` nulls, `1.8–4.8%` duplicates, revenue/AOV shifts) |

---

## 4. Calibration Methodology

- `IsolationForestEngine` fits `StandardScaler + IsolationForest(n_estimators=200)` strictly on the 219 normal training observations and calibrates the decision cutoff on the 73 normal calibration observations using `false_positive_target: 0.05` (`np.quantile(cal_scores, 0.95)`).
- Safeguards require both `min_normal_observations >= 30` and `min_calibration_observations >= 30`, returning `INSUFFICIENT_DATA` otherwise.

---

## 5. Complete-Day Processing & Timezone Standardization

- **Timezone Standard**: All Gold aggregations (`compute_daily_revenue_mart_duckdb`) and completeness checks operate explicitly in **UTC** (`CAST((o.order_timestamp AT TIME ZONE 'UTC') AS DATE)`).
- `generate_orders_dataframe` aligns `window_start` to `00:00:00Z` so `--days 30` generates 30 complete UTC calendar days (`2026-11-12`..`2026-12-11` for default seed/reference date).
- `extract_live_business_observations` computes per-UTC-day `source_coverage_hours`, `first_hour_utc`, and `last_hour_utc` from Silver `orders.parquet` and marks partial days `is_complete_day = 0` with explicit `completeness_reason`.
- Incomplete days are preserved in `telemetry_observations` for auditability and excluded from rolling historical baselines and business anomaly scoring.

---

## 6. Updated Evaluation Results (Before vs After — Synthetic Chronological Holdout)

All numbers below are observed outputs on `SIMULATED_HOLDOUT` (not production accuracy):

### Isolation Forest Comparison

| Pipeline | Phase 2 Recall (42d holdout) | Phase 2.1 Recall (73d holdout) | Phase 2.1 Precision | Phase 2.1 F1 | Phase 2.1 FPR | Phase 2.1 ROC-AUC |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `customers_ingestion` | 0.750 | 1.000 | 0.786 | 0.880 | 0.048 | 0.984 |
| `orders_ingestion` | 0.250 | 0.636 | 0.778 | 0.700 | 0.032 | 0.943 |
| `daily_revenue_mart` | 0.250 | 0.636 | 1.000 | 0.778 | 0.000 | 0.884 |

### Business Metrics & Statistical Comparison

| Pipeline / Stream | Detector | Phase 2 Prec / Recall | Phase 2.1 Prec / Recall | Phase 2.1 F1 | Phase 2.1 FPR | Phase 2.1 ROC-AUC |
| :--- | :--- | :--- | :--- | ---: | ---: | ---: |
| `daily_revenue_mart (business)` | `business_metrics_robust_z` | 0.429 / 1.000 | 0.818 / 1.000 | 0.900 | 0.031 | 1.000 |
| `orders_ingestion` | `statistical_robust_z` | 1.000 / 1.000 | 0.846 / 1.000 | 0.917 | 0.032 | 0.999 |
| `customers_ingestion` | `statistical_robust_z` | 1.000 / 1.000 | 0.647 / 1.000 | 0.786 | 0.097 | 1.000 |
| `daily_revenue_mart` | `statistical_robust_z` | 0.615 / 1.000 | 0.367 / 1.000 | 0.537 | 0.306 | 0.934 |

**Regression Note**: Under the Phase 2.1 simulation (which introduces 4% benign GC/disk duration jitter and subtle integer fluctuations on `daily_revenue_mart` where `records_read` is only 28–31 rows), `statistical_robust_z` experienced higher false positives (`FPR = 0.306`, Precision `0.367`) on `daily_revenue_mart`, whereas `isolation_forest` achieved `Precision = 1.000`, `FPR = 0.000` on the same pipeline.

---

## 7. Remaining Limitations

- Live operational ML scoring requires accumulating at least 30 real executions (`minimum_live_baseline_observations: 30`) per pipeline before activating (`INSUFFICIENT_LIVE_BASELINE` until then).
- Statistical robust Z-scoring on low-cardinality integer row counts (`daily_revenue_mart`, ~30 rows/run) remains sensitive to benign 1-day runtime jitter compared to multivariate Isolation Forest.
- Automated root-cause investigation (Phase 4) and historical replay/recovery (Phase 5) remain outside Phase 2.1 scope.
