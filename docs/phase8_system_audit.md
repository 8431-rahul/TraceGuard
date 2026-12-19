# TraceGuard Phase 8A — Full System Audit

**Audit Date**: 2026-12-18
**Scope**: Complete platform inspection across Phases 1 through 7B.1 (`122` Python source files, `36,387` source LOC, `7` YAML config files, SQLite schema/migrations, `docker-compose.kafka.yml`, `pyproject.toml`, `17` test suites, `15` existing phase docs).

---

## 1. Completed Capabilities Summary (Phases 1 – 7B.1)

| Phase | Subsystem | Verified Capability |
|---|---|---|
| 1 | Ingestion & Batch Observability | Deterministic synthetic e-commerce CSV generation, Bronze/Silver/Gold Parquet pipelines (`customers_ingestion`, `orders_ingestion`, `daily_revenue_mart`), DuckDB Gold mart, reusable Data Quality Engine, Chaos Lab (4 faults), Typer CLI, Streamlit UI |
| 2 / 2.1 / 2.2 | ML Anomaly Detection & Governance | Separate operational & business metric detectors (`IsolationForest`, weekday-aware robust Z-score, business MAD/IQR), 365-day synthetic telemetry, strict provenance isolation (`SIMULATED_TELEMETRY`, `OBSERVED_LOCAL_EXECUTION`, `SYNTHETIC_DEMO`), `ACTIVE`/`ADVISORY_ONLY`/`DISABLED` governance, 3-way chronological calibration |
| 3 / 3.1 | Lineage & OpenLineage | Dataset/pipeline/column lineage graph, OpenLineage `2.0.2` RunEvent emission & local JSON Schema validation with `traceguard_metadata`, separation of operational failure vs stale downstream vs `CONFIRMED_IMPACTED` vs `VALIDATED_RECOVERED` |
| 4 / 4.1 | Local AI & RAG | Localhost-only Ollama integration (`qwen3:4b`, `nomic-embed-text`), SQLite FTS5 + NumPy dense embeddings + RRF, evidence-type chunking/budgeting, deterministic evidence verification, redaction |
| 5 | Intelligent Recovery | Allowlisted deterministic handlers (`RETRY_PIPELINE`, `REPLAY_FROM_RAW`, `REPROCESS_DOWNSTREAM`, `RESTORE_PREVIOUS_VALID_VERSION`, `REVALIDATE_DATASET`, `RECONCILE_OUTPUT`), SHA-256 plan hashing, single-use expiry-enforced human approval, staging + atomic promotion, backups & audit trail |
| 6 / 6.1 | Kafka Event Streaming | Optional single-node Apache Kafka `3.9.1` KRaft (`docker-compose.kafka.yml`, localhost `127.0.0.1:9092`), transactional SQLite outbox, schema validation, deduplication, DLQ, Parquet event archive |
| 7A / 7A.1 | Spark & Iceberg Batch Lakehouse | Local PySpark `4.1.4` + Apache Iceberg `1.12.0` (`HadoopCatalog` + `BareLocalFileSystem 0.1.0`), Bronze/Silver/Gold Iceberg tables, snapshots, `VERSION AS OF` time travel, non-destructive schema evolution, DuckDB vs Spark reconciliation |
| 7B / 7B.1 | Kafka → Spark Streaming → Iceberg | `spark-sql-kafka-0-10_2.13:4.1.4` multi-topic streaming consumer (DLQ excluded), `failOnDataLoss=true` default, `FileSystemBasedCheckpointFileManager`, Arrow-backed micro-batch merges, event-time `1m` tumbling window aggregations, late-event tagging |

---

## 2. Architectural Strengths Verified in Code

- **Clean UI / Service Separation (`0` direct DB/engine imports in `dashboard/`)**: All dashboard sections call service helpers or `dashboard/data_service.py` rather than importing `sqlite3`, `duckdb`, `confluent_kafka`, or `pyspark`. Opening the Streamlit dashboard never triggers Spark, Kafka, or Ollama startup.
- **Zero Circular Imports**: Programmatic import of all `122` modules under `src/traceguard/` succeeded with `0` failures.
- **Strong Core Safety Patterns**:
  - `yaml.safe_load` used consistently (`0` unsafe `yaml.load` calls).
  - `0` bare `except:` blocks; `0` `eval`/`exec`/`shell=True` calls; `0` literal credentials in `src/`.
  - `OllamaClient` strictly restricts URLs to `127.0.0.1` / `localhost` / `::1` with `trust_env = False` and single-request semaphore.
  - `Recovery` enforces plan SHA-256 verification, single-use expiry checks, allowlisted `RecoveryAction` enums, and `ensure_approved_storage_path()` traversal blocking.

---

## 3. Audit Findings: Weaknesses, Duplication & Hardening Targets

### 3.1 Security & Input Validation Gaps
1. **Spark SQL Identifier Interpolation**: `snapshots.py` (`list_table_snapshots`, `query_snapshot_time_travel`), `iceberg_catalog.py` (`inspect_table_metadata`, `ensure_namespaces`, `table_exists`), `schema_evolution.py`, `pipelines.py`, and `writer.py` interpolate `table_fqn` / `ns` / `temp_view` into `spark.sql(f"...")`. While internal tables are fixed constants, CLI flags such as `--table` expose `table_fqn` to user arguments; adding a centralized `validate_spark_identifier()` regex guard removes identifier injection risk.
2. **SQLite Migration Allowlist Guard & Busy Timeout**: `metadata/database.py::_apply_safe_migrations` formats `table_name` and `col_name` from `_COLUMN_MIGRATIONS` into `PRAGMA table_info(...)` and `ALTER TABLE ... ADD COLUMN ...`. Enforcing identifier validation on `_COLUMN_MIGRATIONS` and setting `PRAGMA busy_timeout = 5000;` alongside WAL mode improves concurrency resilience between Streamlit reads and background CLI/Spark runs.
3. **Path Traversal Guard Scope**: `ensure_approved_storage_path` only covers `recovery/`, whereas user-supplied CLI/service path arguments (`--checkpoint-dir`, archive exports) lack a shared canonical path validator in `storage/paths.py`.
4. **Log Redaction Consistency & AI Prompt-Injection Defense**: `monitoring/logger.py` formats structured JSON logs without attaching a `logging.Filter` that applies `redact_text()`, and `ai/redaction.py` omits prompt-injection control stripping/escaping beyond PII regexes.
5. **Undeclared Direct Dependency**: `ai/ollama_client.py` directly imports `requests` (`2.34.2` in `.venv`), which currently resolves only transitively via `streamlit`; adding `"requests==2.34.2"` to `pyproject.toml` makes dependency resolution explicit.

### 3.2 Architecture & Code Duplication
1. **Duplicate Snapshot Query & Parsing Logic**: `spark_engine/pipelines.py` (`_current_snapshot_id`, `_sync_snapshots_to_repo`) duplicates Iceberg snapshot SQL querying and summary parsing implemented in `spark_engine/snapshots.py::list_table_snapshots` and `spark_engine/streaming_writer.py::_latest_snapshot_id`.
2. **Duplicate RSS Process Memory Helpers**: `spark_engine/metrics.py::get_process_rss_mb` and `spark_engine/streaming_reliability.py::_python_rss_mb` / Java RSS inspection overlap slightly; keeping metrics clean without breaking callers is straightforward.
3. **Ad-Hoc Health Checks Across Sections**: Ollama reachability, Kafka broker reachability, SQLite status, storage availability, checkpoint existence, and Spark runtime checks are scattered across modules rather than backing a single unified `HEALTHY` / `DEGRADED` / `OFFLINE` / `NOT_CONFIGURED` / `UNKNOWN` health service.

### 3.3 Reliability, Testing & Operational Gaps
1. **Pytest Marker Hygiene**: `tests/` has `105` passing tests across 17 files, but live Kafka tests (`kafka_live`), live Ollama tests, Spark tests, fast unit tests, and end-to-end tests are not categorized by explicit `[tool.pytest.ini_options].markers` for fast offline CI vs full local validation.
2. **Missing End-to-End Cross-Phase & Fault Matrix Suite**: Individual phases (`1`–`7B.1`) are tested independently, but no single test verifies the complete Batch → Kafka → Spark Streaming → Iceberg → Controlled Failure → Incident → Lineage Impact → RAG Investigation → Recovery Plan/Dry-Run/Approval/Execution → Reconciliation lifecycle (`tests/test_phase8_end_to_end.py`).
3. **Missing Unified Reproducible Setup / Health Automation & Final Portfolio Docs**: Needs scoped Windows PowerShell automation (`scripts/*.ps1`), GitHub Actions CI for fast offline checks, comprehensive architecture/runbook/troubleshooting docs, and portfolio README + demo + resume kit.

### 3.4 Existing Technical Limitations (Retained Intentionally)
1. **Single-Machine Execution**: Spark runs in `local[2]` single-JVM mode; AQE is automatically disabled by Spark on stateful streaming queries. Local benchmarks do not represent multi-node distributed cluster throughput.
2. **Local Non-Authenticated Approval Mode**: Human approval records local operator labels and phrase confirmation (`identity_authenticated=False`); enterprise SSO/OIDC is out of scope for a zero-cloud local platform.
3. **16 GB RAM Co-Scheduling Constraint**: Running Spark (`~1.5 GB` JVM RSS), Kafka (`~440 MB`), and Ollama `qwen3:4b` simultaneously creates memory contention; Spark benchmarks and LLM inference should run sequentially.
4. **HDFS Checksum Warning on Windows**: `BareLocalFileSystem` + `FileSystemBasedCheckpointFileManager` emits benign `.crc` missing-checksum warnings on local state snapshots.
