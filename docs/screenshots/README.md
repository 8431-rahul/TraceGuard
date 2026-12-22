# TraceGuard Dashboard Screenshots

All images in this directory are genuine, unedited PNG captures (`1600x1000`, `100%` zoom) taken directly from the locally executed **TraceGuard Data Operations Control Center** (`traceguard dashboard`) using existing operational metadata, SQLite stores, DuckDB queries, and Apache Iceberg snapshots. No synthetic mockups, AI-generated UI images, or altered metrics are used.

---

## Screenshot Gallery

| File | Dashboard Section | Description |
|---|---|---|
| `01_main_dashboard.png` | **A. Overview & Operations Sidebar** | Displays the top-level Control Center header, sidebar section directory, 6 pipeline KPIs (`93.5%` success rate), and DuckDB Gold revenue summary (`$2,465,348.80` across `30,000` transactions). |
| `02_pipeline_monitoring.png` | **B. Pipeline Monitoring** | Shows latest execution statuses, durations, record counts, and fault markers across all `7` batch and lakehouse pipelines alongside the DuckDB daily revenue trend chart. |
| `03_data_quality.png` | **D. Data Quality** | Presents current null/duplicate/invalid-record metrics, schema validation status (`PASS`), execution trend plots capturing a historical duplicate spike, and the detailed quality check history table. |
| `04_anomaly_detection.png` | **F. Machine Learning Intelligence** | Highlights ML anomaly monitoring (`132` detected anomalies across `SIMULATED` vs `LIVE` sources), severity breakdowns, governance statuses (`ACTIVE` / `ADVISORY_ONLY`), and anomaly scores. |
| `05_data_lineage.png` | **G. Data Lineage & Impact Analysis** | Renders the interactive Plotly dataset-pipeline-dataset DAG (`RAW -> BRONZE -> SILVER -> GOLD` plus Kafka/Iceberg nodes) alongside downstream impact analysis metrics. |
| `06_ai_incident_investigation.png` | **H. AI Incident Intelligence** | Displays a stored, schema-verified local RAG root-cause investigation (`inv-92aeb2f421` for `inc-5d8ca51dcb`) with confirmed facts, hypotheses, and clickable `E001`..`E006` evidence inspection. |
| `07_recovery_execution.png` | **I. Intelligent Recovery Center** | Shows deterministic recovery plan `rplan-2d0ef08054`, SHA-256 plan hash, single-use confirmation phrase approval, locked execution gate, and `VALIDATED` step audit records. |
| `08_kafka_streaming.png` | **J. Real-Time Streaming Operations** | Shows honest `OFFLINE` broker diagnostics (`127.0.0.1:9092`), SQLite outbox/DLQ counters, and all `7` configured Kafka KRaft topics (`CONFIGURED_OFFLINE`). |
| `09_spark_iceberg.png` | **K. Big Data & Lakehouse Operations** | Displays PySpark `4.1.4` (`local[2]`, JDK `21`) runtime readiness, all `8` Apache Iceberg Bronze/Silver/Gold/Streaming table snapshots, and DuckDB reconciliation (`PASSED`). |
| `10_system_health.png` | **M. Unified System Health & Service Readiness** | Reports live readiness across TraceGuard's `14` subsystems (`13` `HEALTHY`, `1` `OFFLINE` for stopped Kafka broker, overall `DEGRADED`) without masking genuine offline states. |

---

### 01. Main Dashboard (`01_main_dashboard.png`)
![TraceGuard Main Dashboard](01_main_dashboard.png)

### 02. Pipeline Monitoring (`02_pipeline_monitoring.png`)
![TraceGuard Pipeline Monitoring](02_pipeline_monitoring.png)

### 03. Data Quality (`03_data_quality.png`)
![TraceGuard Data Quality](03_data_quality.png)

### 04. Anomaly Detection (`04_anomaly_detection.png`)
![TraceGuard Anomaly Detection](04_anomaly_detection.png)

### 05. Data Lineage (`05_data_lineage.png`)
![TraceGuard Data Lineage](05_data_lineage.png)

### 06. AI Incident Investigation (`06_ai_incident_investigation.png`)
![TraceGuard AI Incident Investigation](06_ai_incident_investigation.png)

### 07. Recovery Execution (`07_recovery_execution.png`)
![TraceGuard Recovery Execution](07_recovery_execution.png)

### 08. Kafka Streaming (`08_kafka_streaming.png`)
![TraceGuard Kafka Streaming](08_kafka_streaming.png)

### 09. Spark & Iceberg Lakehouse (`09_spark_iceberg.png`)
![TraceGuard Spark and Iceberg](09_spark_iceberg.png)

### 10. Unified System Health (`10_system_health.png`)
![TraceGuard System Health](10_system_health.png)
