# TraceGuard — System Architecture

TraceGuard is a local-first enterprise Data Observability, Lakehouse Streaming, Local RAG AI Root-Cause Investigation, and Deterministic Recovery Platform engineered for Windows (`16 GB` RAM, zero cloud cost).

```mermaid
flowchart TB
    Gen["Synthetic Data Generator (Faker CSVs)"] --> Batch["Batch Pipelines (customers, orders, daily_revenue)"]
    Batch --> QE["Data Quality Engine & Chaos Lab"]
    QE --> Lake1["Parquet Storage (Bronze / Silver / Gold / Quarantine)"]
    Batch --> Duck["DuckDB 2.0.1 Analytics"]
    Batch --> SQLite[("SQLite Metadata DB (WAL + FTS5)")]

    SQLite --> Outbox["Transactional Outbox"]
    Outbox --> Kafka["Kafka 3.9.1 KRaft (127.0.0.1:9092)"]
    Kafka --> PyCons["Python Consumer + DLQ + Parquet Archive"]
    Kafka --> SparkSS["Spark 4.1.4 Structured Streaming (local[2])"]
    SparkSS --> Iceberg["Apache Iceberg 1.12.0 Warehouse (HadoopCatalog + BareLocalFileSystem)"]

    SQLite --> ML["ML Anomaly Governance (Isolation Forest + Robust Stats)"]
    SQLite --> Lineage["Dataset/Column Lineage & OpenLineage 2.0.2"]
    SQLite --> RAG["Hybrid RAG (FTS5 + NumPy RRF) -> Localhost Ollama (qwen3:4b)"]
    RAG -. "Advisory Only" .-> Recovery["Deterministic Recovery Engine (Approval + Hash + Atomic Swap)"]
    Recovery --> Lake1

    SQLite --> Health["Unified 14-Subsystem Health & Dashboard (Sections A-M)"]
    Duck --> Health
    Iceberg --> Health
```

---

## 1. Technology Stack (Verified Versions)

| Layer | Technology | Pinned Version / Config |
|---|---|---|
| Language & Runtime | Python | `3.12.10` (`.venv`), Java `21` (Temurin JDK) |
| Data & Columnar Analytics | Pandas, PyArrow, DuckDB | `pandas==3.1.2`, `pyarrow==26.0.1`, `duckdb==2.0.1` |
| Distributed Lakehouse | Apache Spark / PySpark, Apache Iceberg | `pyspark==4.1.4`, `iceberg-spark-runtime-4.1_2.13:1.12.0` |
| Windows Local FS | GlobalMentor BareLocalFileSystem | `hadoop-bare-naked-local-fs-0.1.0.jar` (`spark.hadoop.fs.file.impl`) |
| Event Streaming | Apache Kafka KRaft, Confluent Kafka | `apache/kafka:3.9.1`, `confluent-kafka==2.16.2`, `spark-sql-kafka-0-10_2.13:4.1.4` |
| Metadata & Search | SQLite (WAL + FTS5), Pydantic, PyYAML | `pydantic==2.14.4`, `pyyaml==6.0.4` |
| Machine Learning | Scikit-Learn, NumPy, Joblib | `scikit-learn==1.10.0`, `numpy==2.5.5`, `joblib==1.6.0` |
| Local AI & RAG | Ollama (localhost `127.0.0.1:11434`) | `qwen3:4b` (LLM), `nomic-embed-text` (embeddings) |
| CLI, UI & Quality | Typer, Streamlit, Plotly, Pytest, Ruff | `typer==0.29.3`, `streamlit==1.68.0`, `plotly==7.2.0`, `pytest==9.2.0`, `ruff==0.17.7` |

---

## 2. Core Subsystems

- **Batch Ingestion & Data Quality (`pipelines/`, `quality/`, `chaos_lab/`)**: Executes `customers_ingestion`, `orders_ingestion`, and `daily_revenue_mart` topologically, enforces schema/null/duplicate/uniqueness/range/count checks, quarantines invalid records cleanly, and supports 4 non-destructive fault injections.
- **ML Anomaly Detection (`anomaly_detection/`)**: Keeps operational telemetry models (`IsolationForest`, weekday-aware statistical detector) strictly separated from business Gold revenue detectors (`IQR`/MAD), enforces provenance isolation (`SIMULATED_TELEMETRY` vs `OBSERVED_LOCAL_EXECUTION`, `SYNTHETIC_DEMO`), and governs automated incidents via `ACTIVE` / `ADVISORY_ONLY` / `DISABLED`.
- **Lineage & OpenLineage (`lineage/`)**: Tracks dataset/pipeline/column graphs, validates OpenLineage `2.0.2` RunEvents locally against `schemas/openlineage_2_0_2.json`, and distinguishes stale downstream risk (`POTENTIALLY_IMPACTED`) from verified corruption (`CONFIRMED_IMPACTED`) and `VALIDATED_RECOVERED`.
- **Local AI Investigation (`ai/`)**: Collects redacted operational evidence (zero raw customer/order rows), applies evidence-aware chunking and budgeting, retrieves top evidence via FTS5 + NumPy RRF, and validates structured JSON reports against `InvestigationReport`.
- **Deterministic Recovery (`recovery/`)**: Enforces SHA-256 immutable plan hashing, single-use expiry-checked human approval (`APPROVE PLAN <id>`), dry-run simulation, staging execution, backup vaulting, logical reconciliation, and atomic file replacement (`os.replace`).
- **Kafka Streaming (`streaming/`)**: Uses SQLite transactional outbox (`streaming_outbox`) so offline brokers never block batch pipelines; routes invalid schemas to `traceguard.dlq` and archives events to Parquet.
- **Spark & Iceberg Lakehouse (`spark_engine/`)**: Runs local JVM `local[2]` batch jobs (`bronze.*`, `silver.*`, `gold.daily_revenue`) and multi-topic Kafka Structured Streaming (`streaming.operational_events`, `streaming.rejected_events`, `streaming.pipeline_metrics_1m`) with `failOnDataLoss=true`, Arrow micro-batch merges, and time travel (`VERSION AS OF`).
- **Docker Isolation**: TraceGuard Kafka runs strictly under Compose project `-p traceguard-kafka` (`docker-compose.kafka.yml`) on `127.0.0.1:9092`, preserving unrelated Docker projects (`css_ams`).
