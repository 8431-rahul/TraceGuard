# TraceGuard — Dashboard Screenshot Capture Report

- **Capture Date:** 2026-12-22
- **Dashboard Endpoint:** `http://127.0.0.1:8501/` (launched read-only from the original project's existing `.venv` against existing operational data)
- **Browser Viewport & Zoom:** `1600 x 1000` (`deviceScaleFactor: 1`, `100%` zoom), dark Streamlit theme, zero loading overlays or error modals
- **Screenshots Captured:** `10 / 10` (`0` missing, `10` distinct SHA-256 digests)

---

## 1. Captured Screenshots Inventory

| # | Filename | Exact Path | Dimensions | Size (Bytes) | Dashboard Section Captured |
|---|---|---|---:|---:|---|
| 1 | `01_main_dashboard.png` | `docs/screenshots/01_main_dashboard.png` | `1600x1000` | `252,277` | Sidebar, **A. Overview** KPIs & Gold summary, **B. Pipeline Monitoring** |
| 2 | `02_pipeline_monitoring.png` | `docs/screenshots/02_pipeline_monitoring.png` | `1600x1000` | `158,292` | **B. Pipeline Monitoring** (full-width 9-column table + Gold Daily Revenue chart) |
| 3 | `03_data_quality.png` | `docs/screenshots/03_data_quality.png` | `1600x1000` | `199,264` | **D. Data Quality** (KPIs, null/duplicate trend charts, Quality Check History) |
| 4 | `04_anomaly_detection.png` | `docs/screenshots/04_anomaly_detection.png` | `1600x1000` | `172,411` | **F. Machine Learning Intelligence** (`D. Anomaly Overview & Monitoring` — 132 anomalies, Simulated vs Live chart, scores/severity table) |
| 5 | `05_data_lineage.png` | `docs/screenshots/05_data_lineage.png` | `1600x1000` | `225,395` | **G. Data Lineage & Impact Analysis** (`B. Lineage Explorer` interactive Plotly DAG + `C. Downstream Impact Analysis`) |
| 6 | `06_ai_incident_investigation.png` | `docs/screenshots/06_ai_incident_investigation.png` | `1600x1000` | `177,716` | **H. AI Incident Intelligence** (`D. Investigation Findings` for stored `inv-92aeb2f421` + `E. Evidence Inspector` `E001`) |
| 7 | `07_recovery_execution.png` | `docs/screenshots/07_recovery_execution.png` | `1600x1000` | `163,080` | **I. Intelligent Recovery Center** (`C/D/E` Dry-run, SHA-256 plan hash, approval, locked execute button, and `VALIDATED` step audit) |
| 8 | `08_kafka_streaming.png` | `docs/screenshots/08_kafka_streaming.png` | `1600x1000` | `191,158` | **J. Real-Time Streaming Operations** (honest `OFFLINE` broker state, 7 configured topics, SQLite outbox/DLQ counters) |
| 9 | `09_spark_iceberg.png` | `docs/screenshots/09_spark_iceberg.png` | `1600x1000` | `260,194` | **K. Big Data & Lakehouse Operations** (Spark `4.1.4` / JDK `21` readiness, 8 Iceberg table snapshots, batch run & DuckDB reconciliation) |
| 10 | `10_system_health.png` | `docs/screenshots/10_system_health.png` | `1600x1000` | `223,799` | **M. Unified System Health & Service Readiness** (`13` `HEALTHY`, `1` `OFFLINE` Kafka broker, overall `DEGRADED`; `Summary` column hidden via Streamlit's UI column-visibility toggle to exclude the local `HadoopCatalog` filesystem path) |

---

## 2. Screenshots Not Captured
None — all `10 / 10` requested screenshots were captured cleanly from the live local dashboard without generating synthetic data or running mutating operations.

---

## 3. Documentation & Gallery Updates
- **`docs/screenshots/README.md`**: Replaced the capture placeholder guide with a full 10-image gallery table, one-sentence descriptions, and embedded previews.
- **`README.md`**: Added the `## Dashboard Screenshots` section featuring a 6-screenshot portfolio highlight grid (`01_main_dashboard.png`, `04_anomaly_detection.png`, `05_data_lineage.png`, `06_ai_incident_investigation.png`, `09_spark_iceberg.png`, `10_system_health.png`) and linked to `docs/screenshots/README.md` while preserving all existing technical documentation.

---

## 4. Final Validation Results
1. **PNG Integrity & Uniqueness**: All `10` files verified with valid PNG headers, `1600x1000` dimensions, non-zero byte sizes (`158,292`–`260,194` bytes), and `10` unique SHA-256 hashes.
2. **Markdown & Image Links**: All relative image links in `README.md` and `docs/screenshots/README.md` resolve cleanly (`0` broken links across the repository).
3. **Privacy, Secrets & Authenticity Audit**:
   - `0` personal names/usernames, `0` user home directory paths, `0` local `HadoopCatalog` or project filesystem paths, and `0` credentials/tokens are visible in any of the `10` screenshots or documentation updates.
   - *Genuine Framing Correction for `10_system_health.png`*: The initial capture exposed a local `HadoopCatalog` directory path inside the `iceberg_catalog` row's `Summary` column. `10_system_health.png` was recaptured from the live dashboard at `1600x1000` with the sidebar expanded and the `Summary` column hidden via Streamlit's built-in `Show/hide columns` dataframe menu—preserving genuine `Subsystem`, `Category`, `Status` (`HEALTHY` / `OFFLINE`), `Latency (ms)`, and all 5 overall metric cards (`Overall Status: DEGRADED`, `13` Healthy, `1` Offline) without altering code or image pixels.
   - *Layout Constraint Disclosure*: Streamlit's default `st.dataframe` renders a fixed-height scrollable box showing `10` subsystem rows (`sqlite_metadata` through `ollama_service`) while the summary metrics above the table accurately reflect all `14` components (`13 + 0 + 1 + 0 = 14`).
4. **Protection Rules Preserved**:
   - Original project source, databases, Parquet/Iceberg files, checkpoints, Kafka topics/offsets, and Docker containers (`css_ams`, `traceguard-kafka`) remain untouched.
   - The temporary Streamlit server process was stopped cleanly after capture; no Git initialization, commits, or pushes were executed.
