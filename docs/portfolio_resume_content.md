# TraceGuard — Portfolio & Resume Kit

*Note: All claims, metrics, and deliverables below reflect verified implementation and local single-machine (`16 GB` RAM) benchmarks in TraceGuard — zero fabricated employment history or production cluster claims.*

---

## A. Project Title
**TraceGuard — Local-First Data Observability, Streaming Lakehouse & Deterministic Recovery Platform**

## B. One-Paragraph Project Summary
TraceGuard is an end-to-end local Data Engineering and Reliability platform built with Python `3.12`, Apache Spark `4.1.4`, Apache Iceberg `1.12.0`, Apache Kafka `3.9.1` (KRaft), DuckDB `2.0.1`, SQLite (WAL + FTS5), scikit-learn, and localhost Ollama (`qwen3:4b`). It combines layered Bronze/Silver/Gold Parquet & Iceberg pipelines, configurable data-quality gates with quarantine isolation, provenance-isolated ML anomaly detection, dataset/column lineage with OpenLineage `2.0.2` validation, evidence-grounded local RAG root-cause analysis, and a deterministic human-approved recovery engine featuring SHA-256 plan hashes, dry runs, backup vaulting, and atomic promotion.

## C. Technically Strong Resume Bullets
- Engineered a layered **Bronze / Silver / Quarantine / Gold** batch & **Apache Iceberg `1.12.0`** lakehouse platform using **PySpark `4.1.4`** and **DuckDB `2.0.1`**, achieving **`2.20M rows/s`** vectorized DuckDB median throughput vs **`88.5K rows/s`** Spark `local[2]` warm throughput on a **`250,000`-order** benchmark with **`0.0` revenue reconciliation delta**.
- Built an optional single-node **Apache Kafka `3.9.1` KRaft** event backbone backed by a **SQLite transactional outbox** (`streaming_outbox`) and **Spark Structured Streaming** (`failOnDataLoss=true`, Arrow-backed `MERGE INTO` deduplication, DLQ rejection routing, and `1`-minute event-time watermarks), reaching **`118.14 input rows/s`** peak micro-batch throughput with zero duplicate commits across checkpoint restarts.
- Implemented a **dataset- and column-level lineage engine** emitting schema-validated **OpenLineage `2.0.2` RunEvents** (`traceguard_metadata` facet) that separates operational execution blocks (`DEPENDENCY_BLOCKED`, stale downstream risk) from verified data corruption (`CONFIRMED_IMPACTED`) and `VALIDATED_RECOVERED`.
- Architected a governance-hardened **ML anomaly detection** subsystem isolating operational telemetry (`IsolationForest`, weekday-aware robust Z-score) from Gold revenue detectors across **365-day** synthetic history, enforcing strict provenance separation and `ACTIVE` / `ADVISORY_ONLY` / `DISABLED` false-positive controls.
- Designed an **advisory-only Hybrid RAG investigation service** (SQLite FTS5 + NumPy dense embeddings via RRF, **`9.42 ms`** median retrieval) paired with a **deterministic human-approved recovery engine** enforcing allowlisted actions, immutable SHA-256 plan hashing, single-use confirmation, isolated staging, and atomic `os.replace` rollback/promotion.
- Hardened platform security and observability across **122 Python modules** (`14`-subsystem health monitor, redacting JSON log filter, Spark SQL identifier validation, canonical path-traversal guards, scoped PowerShell automation, and GitHub Actions offline CI).

## D. Complete Technology Stack
Python `3.12.10` • Apache Spark / PySpark `4.1.4` • Apache Iceberg `1.12.0` (`HadoopCatalog` + `BareLocalFileSystem 0.1.0`) • Apache Kafka `3.9.1` KRaft & `confluent-kafka` • DuckDB `2.0.1` • SQLite (WAL + FTS5) • Pandas & PyArrow • Scikit-Learn, NumPy & Joblib • OpenLineage `2.0.2` JSON Schema • Localhost Ollama (`qwen3:4b`, `nomic-embed-text`) • Pydantic & PyYAML • Typer & Rich • Streamlit & Plotly • Pytest, Ruff, GitHub Actions & PowerShell

## E. Three Measurable Achievements (Verified Locally)
1. **Batch Engine Characterization (`250,000` orders)**: Reproducibly benchmarked DuckDB (`0.1134 s` warm median, `2,202,643.17 rows/s`) against local Spark `local[2]` (`2.7115 s` warm median, `88,545.73 rows/s`, `1180.93 MB` Java RSS) with exact output reconciliation (`60` Gold daily rows, `0.0` total revenue discrepancy).
2. **Zero-Duplicate Streaming Restart Integrity**: Validated `113` valid + `2` malformed live Kafka events end-to-end across checkpoint restarts and watermark flushing into `1796` cumulative Iceberg operational rows (`zero_duplicates_verified=True`, `missing_published_event_ids=[]`, `1.67 s` per ~200-event micro-batch) within a `2.17 GB` combined footprint on a `16 GB` laptop.
3. **Sub-10ms Hybrid Retrieval & 5-Second Staged Recovery**: Achieved `9.42 ms` median hybrid RAG retrieval across SQLite FTS5 + dense vectors and `4.776 s` median `REPLAY_FROM_RAW` recovery (`plan -> dry-run -> approve -> stage -> validate -> reconcile -> atomic promote` on `300` orders) with automated rollback verified under forced promotion failure.

## F. GitHub Project Description (Short)
`Local-first Data Observability, Kafka -> Spark Structured Streaming -> Iceberg Lakehouse, OpenLineage, ML Anomaly Governance, Local RAG AI Investigation, and Human-Approved Deterministic Recovery platform in Python 3.12.`

## G. Portfolio Website Project Blurb
**TraceGuard** is a local enterprise Data Reliability & Lakehouse Engineering platform demonstrating how modern data teams detect pipeline failures, isolate toxic records, trace downstream column impact, investigate root causes with privacy-preserving local RAG (`Ollama`), stream operational telemetry through Kafka KRaft and Spark Structured Streaming into Apache Iceberg snapshots, and execute deterministic, human-approved pipeline recovery — all reproducibly on a single `16 GB` Windows machine with zero cloud spend.

## H. Short LinkedIn Project Announcement Draft
Excited to share **TraceGuard**, a local-first Data Observability & Streaming Lakehouse engineering project built to explore real-world data reliability patterns end-to-end without cloud infrastructure:

- Layered **Bronze / Silver / Quarantine / Gold** pipelines in Parquet + **Apache Iceberg `1.12.0`** & **DuckDB `2.0.1`**
- Event-driven **Apache Kafka `3.9.1` KRaft** + transactional SQLite outbox + **PySpark `4.1.4`** Structured Streaming (`1m` watermarks, `failOnDataLoss=true`, idempotent `MERGE INTO`)
- Dataset & column lineage with schema-validated **OpenLineage `2.0.2`** RunEvents
- Provenance-isolated **ML anomaly governance** + evidence-grounded local RAG (`Ollama qwen3:4b`)
- **Deterministic, human-approved recovery engine** with SHA-256 plan hashes, dry runs, backup vaulting, and atomic promotion

Included full security auditing, failure/resilience test coverage, unified 14-subsystem health checks, and reproducible `250k`-order multi-trial benchmarks. Check out the repo & architecture docs! `#DataEngineering #ApacheSpark #ApacheIceberg #ApacheKafka #DataObservability`
