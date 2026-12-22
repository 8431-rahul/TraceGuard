# TraceGuard — AI-Powered Data Observability & Intelligent Recovery Platform

**Phases 1–8 Complete: Batch Observability, ML Anomaly Governance, OpenLineage, Local RAG AI, Deterministic Recovery, Kafka KRaft Streaming, Spark + Apache Iceberg Lakehouse & Production Hardening.**

TraceGuard is a local-first, portfolio-grade **Data Engineering & Data Reliability platform** engineered for Windows (`16 GB` RAM, Python `3.12.10`, zero cloud cost). It monitors pipeline execution, enforces configurable data-quality gates, detects operational and business anomalies, tracks dataset/column lineage, investigates incidents via localhost RAG (`Ollama`), streams operational telemetry through Kafka into Apache Iceberg snapshots, and executes deterministic, human-approved data recovery.

---

## 1. Problem Statement & Why TraceGuard Exists

Modern data platforms fail silently when upstream producers introduce schema drift, null bursts, duplicate deliveries, or sudden volume drops. Basic cron logs or exit codes miss subtle regressions—for example, a pipeline succeeding in `0` errors while writing `25%` fewer records—causing corrupt or stale data to propagate into Gold analytical marts.

TraceGuard solves this in one cohesive platform:
1. Never mutate raw sources; quarantine invalid records before Silver promotion.
2. Never confuse synthetic telemetry baselines with real local executions, nor confuse upstream pipeline failures with proven downstream corruption.
3. Never let an LLM execute SQL, shell commands, or file writes—keep AI strictly **advisory** while recovery remains **deterministic and human-approved**.

---

## 2. Key Capabilities

- **Layered Batch Lakehouse (`Bronze / Silver / Quarantine / Gold`)**: Parquet pipelines (`customers_ingestion`, `orders_ingestion`, `daily_revenue_mart`) + DuckDB `2.0.1` analytical queries + non-destructive Chaos Lab (`4` fault scenarios).
- **ML Anomaly Governance**: Separate `IsolationForest` & weekday-aware statistical models for operational telemetry vs business Gold metrics across `365`-day synthetic history, enforcing `SIMULATED_TELEMETRY` vs `OBSERVED_LOCAL_EXECUTION` isolation and `ACTIVE` / `ADVISORY_ONLY` / `DISABLED` gates.
- **Data Lineage & OpenLineage `2.0.2`**: Dataset, pipeline, and column lineage graphs with local JSON-Schema-validated OpenLineage RunEvents (`traceguard_metadata`), distinguishing stale downstream (`POTENTIALLY_IMPACTED`) from verified data impact (`CONFIRMED_IMPACTED`) and `VALIDATED_RECOVERED`.
- **Localhost RAG Incident Intelligence**: SQLite FTS5 + NumPy dense embeddings fused via RRF (`9.42 ms` median retrieval), strict PII redaction + prompt-injection delimiter neutralization, deterministic citation verification, powered locally by `qwen3:4b` & `nomic-embed-text` (`127.0.0.1:11434`).
- **Deterministic Human-Approved Recovery**: Allowlisted handlers (`RETRY_PIPELINE`, `REPLAY_FROM_RAW`, `REPROCESS_DOWNSTREAM`, `RESTORE_PREVIOUS_VALID_VERSION`, `REVALIDATE_DATASET`, `RECONCILE_OUTPUT`), SHA-256 plan hashes, single-use confirmation phrases, dry-run validation, isolated staging, backup vaulting, and atomic `os.replace` promotion/rollback.
- **Kafka KRaft + Transactional Outbox**: Optional single-node Apache Kafka `3.9.1` KRaft (`-p traceguard-kafka`, `127.0.0.1:9092`), fail-open SQLite outbox (`streaming_outbox`), consumer deduplication, `traceguard.dlq`, and Parquet archival.
- **Spark `4.1.4` + Apache Iceberg `1.12.0`**: Local `local[2]` JVM Iceberg `HadoopCatalog` (`BareLocalFileSystem 0.1.0`), `VERSION AS OF` time travel, non-destructive schema evolution, and multi-topic Kafka Structured Streaming (`failOnDataLoss=true`, Arrow-backed `MERGE INTO`, `1m` tumbling window watermarks).
- **14-Subsystem Health & Enterprise UI**: Unified `traceguard health` monitor (`HEALTHY` / `DEGRADED` / `OFFLINE` / `NOT_CONFIGURED` / `UNKNOWN`) and Streamlit Control Center (**Sections A–M**) that never auto-starts Spark, Kafka, or Ollama on open.

---

## 3. System & Data Flow Architecture

```mermaid
flowchart TB
    Raw["Raw CSVs (data/raw)"] --> Batch["Batch Pipelines & Quality Gates"]
    Batch --> Parquet["Parquet (Bronze / Silver / Quarantine / Gold)"]
    Batch --> Duck["DuckDB 2.0.1 Analytics"]
    Batch --> SQLite[("SQLite (WAL + FTS5 + Outbox)")]

    SQLite --> Outbox["OutboxDispatcher"]
    Outbox --> Kafka["Kafka 3.9.1 KRaft (127.0.0.1:9092)"]
    Kafka --> PyCons["Python Consumer + DLQ + Archive"]
    Kafka --> SparkSS["Spark 4.1.4 Structured Streaming"]
    SparkSS --> Iceberg["Apache Iceberg 1.12.0 Warehouse (HadoopCatalog)"]

    SQLite --> ML["ML Governance (Isolation Forest / Robust Stats)"]
    SQLite --> Lineage["Lineage & OpenLineage 2.0.2"]
    SQLite --> RAG["Hybrid RAG (FTS5 + NumPy RRF) -> Local Ollama"]
    RAG -. "Advisory Only" .-> Recovery["Deterministic Recovery (Dry-Run + Approval + Atomic Swap)"]
    Recovery --> Parquet

    SQLite & Duck & Iceberg --> UI["Unified Health & Control Center (Sections A-M)"]
```

See detailed architecture diagrams in [docs/system_architecture.md](docs/system_architecture.md) and [docs/data_flow_architecture.md](docs/data_flow_architecture.md).

---

## 4. Technology Stack

| Domain | Technologies (Pinned in [pyproject.toml](pyproject.toml)) |
|---|---|
| Core & Storage | Python `3.12.10`, Pandas `3.1.2`, PyArrow `26.0.1`, DuckDB `2.0.1`, SQLite (WAL + FTS5) |
| Lakehouse & Streaming | PySpark `4.1.4`, Apache Iceberg `1.12.0`, Hadoop `3.4.2`, `BareLocalFileSystem 0.1.0`, Apache Kafka `3.9.1`, `confluent-kafka 2.16.2` |
| ML & Local AI | Scikit-Learn `1.10.0`, NumPy `2.5.5`, Joblib `1.6.0`, Ollama (`qwen3:4b`, `nomic-embed-text`) |
| Contracts, UI & Ops | Pydantic `2.14.4`, PyYAML `6.0.4`, JSON Schema `4.26.0`, Typer `0.29.3`, Streamlit `1.68.0`, Plotly `7.2.0` |
| Quality & CI | Pytest `9.2.0`, Ruff `0.17.7`, GitHub Actions, Scoped PowerShell scripts (`scripts/`) |

---

## 5. End-to-End Domain Examples

- **Data Lineage & OpenLineage**: Column & dataset trace across `raw.orders -> bronze.orders -> silver.orders -> gold.daily_revenue` with OpenLineage `2.0.2` RunEvents (`traceguard_metadata`) differentiating `DEPENDENCY_BLOCKED` staleness from `CONFIRMED_IMPACTED` corruption ([docs/phase3_1_lineage_hardening.md](docs/phase3_1_lineage_hardening.md)).
- **Local AI Investigation**: `traceguard ai investigate --incident <incident-id>` retrieves top `6` redacted operational chunks (`E001`..`E006`), formats schema-validated JSON via `qwen3:4b`, and strips unverified citations before surfacing findings ([docs/phase4_1_rag_optimization.md](docs/phase4_1_rag_optimization.md)).
- **Intelligent Recovery**: `traceguard recovery plan --incident <id> --action REPLAY_FROM_RAW` -> `dry-run --plan <plan-id>` -> `approve --plan <plan-id> --operator "demo-operator" --phrase "APPROVE PLAN <plan-id>"` -> `execute --plan <plan-id>` (stages clean output, validates via `DataQualityEngine`, reconciles metrics, and promotes atomically) ([docs/phase5_recovery_architecture.md](docs/phase5_recovery_architecture.md)).
- **Kafka & Spark Iceberg Lakehouse**: Multi-topic Kafka KRaft ingestion into `traceguard.streaming.operational_events`, `rejected_events`, and `pipeline_metrics_1m` with `VERSION AS OF` snapshot history ([docs/phase7b_1_live_kafka_validation.md](docs/phase7b_1_live_kafka_validation.md)).

---

## 6. Measured Local Benchmarks (`16 GB` Windows 11 Laptop)

*(All benchmarks run locally on synthetic data; see full report in [docs/phase8_performance_benchmarks.md](docs/phase8_performance_benchmarks.md).)*

| Workload | Cold / Init | Median (3 Warm Trials) | p95 | Throughput | Memory Notes |
|---|---|---|---|---|---|
| DuckDB `2.0.1` (`250,000` orders -> Gold) | `0.1442 s` | `0.1134 s` | `0.1162 s` | `2,202,643.17 rows/s` | `5.47 KB` Parquet |
| Spark `4.1.4` `local[2]` (`250,000` orders) | `9.05 s` init + `13.50 s` cold | `2.7115 s` | `3.1485 s` | `88,545.73 rows/s` | `1180.93 MB` Java RSS, `220.86 MB` Python RSS |
| Kafka Live Publishing (`100` events/trial) | `1.6083 s` | `1.1157 s` | `1.6083 s` | `89.63 events/s` | Kafka KRaft `440–509 MB` |
| Spark Streaming -> Iceberg Micro-Batches | `9.8948 s` (`193` rows) | `1.6675–2.2221 s` | `3.0389 s` | Peak `118.14 input rows/s` | Combined peak `2166.98 MB` |
| Hybrid RAG Retrieval (`FTS5 + NumPy RRF`) | `10.82 ms` | `9.42 ms` | `10.82 ms` | ~`106 queries/s` | Pre-indexed embeddings |
| Local LLM (`qwen3:4b`, sequential post-Spark) | `8.50 s` load | `14.45 s` (short probe) | — | `12.58 tok/s` (short) / `0.12 tok/s` (2193-tok loaded run) | Never co-run with Spark JVM |
| Deterministic Recovery (`300` orders) | `4.6518 s` | `4.776 s` | `5.2219 s` | `62.81 orders/s` | Full stage, quality & swap |

---

## 7. Quickstart & Windows PowerShell Commands

> **Fresh Clone Prerequisites:** Complete Python `3.12` venv setup, set `JAVA_HOME` (see [.env.example](.env.example); TraceGuard reads app config from `config/*.yaml`), and download the `6` pinned Spark/Iceberg/Kafka Maven Central JARs into `~/.ivy2.5.2/jars/` and `.cache/spark-jars/` using the verified SHA-256 script in [docs/deployment_guide.md](docs/deployment_guide.md).

```powershell
# 1. Create virtual environment, initialize workspace, & verify environment
py -3.12 -m venv .venv
.\.venv\Scripts\pip install -e ".[dev]"
.\scripts\setup_traceguard.ps1

# 2. Run 14-subsystem health checks & explore CLI commands
.\scripts\run_health_checks.ps1
.\.venv\Scripts\traceguard.exe --help

# 3. Generate synthetic datasets & execute batch Bronze -> Silver -> Gold pipelines
.\.venv\Scripts\traceguard.exe init-demo-data
.\.venv\Scripts\traceguard.exe run-all

# 4. Run ML anomaly detection & evaluation
.\.venv\Scripts\traceguard.exe ml generate-history
.\.venv\Scripts\traceguard.exe ml train
.\.venv\Scripts\traceguard.exe ml evaluate
.\.venv\Scripts\traceguard.exe ml detect --source simulated

# 5. Start optional Kafka KRaft broker (-p traceguard-kafka) & dispatch/consume events
.\scripts\start_traceguard_streaming.ps1
.\.venv\Scripts\traceguard.exe streaming topics init
.\.venv\Scripts\traceguard.exe streaming dispatch
.\.venv\Scripts\traceguard.exe streaming metrics

# 6. Run Apache Spark 4.1.4 + Apache Iceberg 1.12.0 batch & live streaming checks
.\.venv\Scripts\traceguard.exe spark validate
.\.venv\Scripts\traceguard.exe spark run-batch
.\.venv\Scripts\traceguard.exe spark streaming run --available-now
.\.venv\Scripts\traceguard.exe spark streaming test --events 100
.\scripts\stop_traceguard_streaming.ps1

# 7. Investigate incidents with Local RAG (Ollama) & run human-approved recovery
.\.venv\Scripts\traceguard.exe ai index
.\.venv\Scripts\traceguard.exe ai investigate --incident <incident-id>
.\.venv\Scripts\traceguard.exe recovery plan --incident <incident-id> --action REPLAY_FROM_RAW
.\.venv\Scripts\traceguard.exe recovery dry-run --plan <plan-id>
.\.venv\Scripts\traceguard.exe recovery approve --plan <plan-id> --operator "demo-operator" --phrase "APPROVE PLAN <plan-id>"
.\.venv\Scripts\traceguard.exe recovery execute --plan <plan-id>

# 8. Execute offline CI tests, full local validation, & launch Control Center
.\.venv\Scripts\pytest.exe -m "not spark and not kafka_live and not ollama_live"
.\scripts\run_full_validation.ps1
.\.venv\Scripts\traceguard.exe dashboard
```

---

## Dashboard Screenshots

Genuine screenshots captured at `1600x1000` from the locally executed **TraceGuard Data Operations Control Center** (see [docs/screenshots/README.md](docs/screenshots/README.md) for all `10` captures):

| Main Dashboard | Anomaly Detection |
|---|---|
| ![TraceGuard Main Dashboard](docs/screenshots/01_main_dashboard.png) | ![TraceGuard Anomaly Detection](docs/screenshots/04_anomaly_detection.png) |

| Data Lineage | AI Incident Investigation |
|---|---|
| ![TraceGuard Data Lineage](docs/screenshots/05_data_lineage.png) | ![TraceGuard AI Incident Investigation](docs/screenshots/06_ai_incident_investigation.png) |

| Spark & Iceberg Lakehouse | Unified System Health |
|---|---|
| ![TraceGuard Spark and Iceberg](docs/screenshots/09_spark_iceberg.png) | ![TraceGuard System Health](docs/screenshots/10_system_health.png) |

---

## 8. Testing Summary, Hardware & Limitations

- **Testing & CI Organization**: Pytest markers (`unit`, `integration`, `spark`, `kafka_live`, `ollama_live`, `end_to_end`) power fast offline CI ([.github/workflows/ci.yml](.github/workflows/ci.yml)) via `pytest -m "not spark and not kafka_live and not ollama_live"` and full local validation including Spark, Iceberg, live Kafka, E2E, failure resilience, and `AppTest`.
- **Hardware Requirements & Known Limitations**:
  1. Single-machine `local[2]` Spark JVM execution—not a multi-node distributed cluster.
  2. Spark JVM (`~1.5 GB` RSS) + Kafka KRaft (`~440 MB`) + Ollama `qwen3:4b` should run **sequentially** on `16 GB` RAM (`docs/deployment_guide.md`).
  3. Local approvals record unauthenticated operator labels (`identity_authenticated=False`); production multi-tenant deployment would layer OIDC/RBAC auth and external metadata/object stores.
  4. `BareLocalFileSystem` emits benign Windows `.crc` missing-checksum warnings on local state stores.

## 9. Future Improvements
- Multi-node Spark on Kubernetes/EMR with REST Iceberg Catalog (`S3` / `GCS` / `ADLS`)
- Multi-broker Kafka cluster with SASL/TLS & Confluent Schema Registry
- OIDC/RBAC operator authentication for recovery approvals & Prometheus/OpenTelemetry exporters

## 10. Documentation Index
- [System Audit](docs/phase8_system_audit.md) • [Architecture](docs/system_architecture.md) • [Data Flow](docs/data_flow_architecture.md) • [ADRs](docs/architecture_decisions.md)
- [Security Review](docs/phase8_security_review.md) • [Performance Benchmarks](docs/phase8_performance_benchmarks.md) • [End-to-End & Fault Validation](docs/end_to_end_validation.md)
- [Deployment Guide](docs/deployment_guide.md) • [Operations Runbook](docs/operations_runbook.md) • [Troubleshooting](docs/troubleshooting.md)
- [Demo Script](docs/portfolio_demo_script.md) • [Resume & Portfolio Content](docs/portfolio_resume_content.md)
