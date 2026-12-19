# TraceGuard Architecture Decision Records (ADRs)

This document records the core architectural decisions across Phases 1–8 of **TraceGuard**, balancing production-style data engineering patterns with strict zero-cloud, single-machine (`16 GB` RAM Windows laptop) constraints.

---

## ADR-001: SQLite Operational Metadata Store + DuckDB Analytical Engine + Parquet/Iceberg Storage
- **Decision**: Use local SQLite (WAL mode, `foreign_keys=ON`, FTS5) as the authoritative transactional store for runs, quality checks, incidents, ML governance, lineage, RAG chunks, recovery audit, and Kafka outbox; pair it with DuckDB for fast local columnar queries and PyArrow Parquet + Apache Iceberg (`HadoopCatalog`) for data lakes.
- **Rationale**: Avoids heavy external RDBMS/metastore services (PostgreSQL/Hive Metastore) while maintaining ACID transactional guarantees, FTS5 hybrid search, and explicit schema migrations.
- **Trade-offs**: Single-writer SQLite concurrency requires bounded write transactions (`busy_timeout = 5000`); mitigated by storing bulk analytics in Parquet/Iceberg rather than SQLite.

## ADR-002: Strict Separation of Operational ML & Business Metric Detectors + Provenance Isolation
- **Decision**: Never merge operational performance telemetry (`duration`, `throughput`, `null_percentage`) with business aggregates (`daily_revenue`, `transaction_count`) into one model, and strictly isolate `execution_provenance` (`SIMULATED_TELEMETRY`, `OBSERVED_LOCAL_EXECUTION`) from `business_data_provenance` (`SYNTHETIC_DEMO`, `PUBLIC_DATA`, `PRODUCTION_DATA`).
- **Rationale**: Prevents synthetic benchmark baselines (`~1.15s` simulated duration) from triggering false anomalies on real local executions (`~0.36s`), and prevents `ADVISORY_ONLY` detectors from opening automated incidents.

## ADR-003: Dual-Track Dataset & Column Lineage with Stale vs Confirmed Impact Semantics
- **Decision**: Model datasets, pipelines, and columns in SQLite-backed graphs alongside local schema-validated OpenLineage `2.0.2` RunEvents (`traceguard_metadata` custom facet). Distinguish `PIPELINE_FAILED` / `DEPENDENCY_BLOCKED` (`POTENTIALLY_IMPACTED`, stale) from verified integrity corruption (`CONFIRMED_IMPACTED`) and `VALIDATED_RECOVERED`.
- **Rationale**: An upstream failure renders downstream outputs stale, not automatically corrupt; preserving prior `VALID` versions avoids unnecessary data loss and enables safe rollback.

## ADR-004: Localhost-Only Evidence-Grounded RAG (`qwen3:4b` + `nomic-embed-text`)
- **Decision**: Restrict AI inference strictly to `127.0.0.1:11434` (`trust_env=False`, concurrency=1), store redacted operational metadata/log/doc chunks (never raw customer/order business rows), fuse SQLite FTS5 + NumPy dense embeddings via RRF with per-evidence-type caps, and verify citations deterministically.
- **Rationale**: Eliminates paid cloud AI dependencies and ensures operational hallucinations are caught before operator review.

## ADR-005: Advisory AI vs Deterministic, Human-Approved Allowlisted Recovery
- **Decision**: AI only recommends structured actions; the recovery engine independently validates allowlisted `RecoveryAction` enums, computes immutable SHA-256 plan hashes, enforces expiration and single-use human approval phrases, stages outputs in isolated directories, backs up existing files, and promotes atomically only after `DataQualityEngine` and business reconciliation pass.
- **Rationale**: Guarantees the LLM can never execute arbitrary SQL, Python, shell commands, or filesystem overwrites.

## ADR-006: Optional Single-Node Apache Kafka KRaft + Transactional Outbox
- **Decision**: Deploy Apache Kafka `3.9.1` in KRaft mode (no ZooKeeper) inside an explicit Compose profile (`-p traceguard-kafka`), persisting events first to SQLite (`streaming_outbox`) so TraceGuard batch/recovery pipelines remain fully operational when the broker is offline.
- **Rationale**: Demonstrates event-driven architecture (idempotent producer, consumer deduplication, DLQ, Parquet archival) while keeping Kafka optional and resource-bounded (`<= 1 GB` container limit) alongside existing protected Docker projects (`css_ams`).

## ADR-007: Native Windows PySpark `4.1.4` + Iceberg `1.12.0` (`BareLocalFileSystem`)
- **Decision**: Run PySpark locally in `local[2]` mode (`2 GB` driver memory) with `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`, `com.globalmentor.apache.hadoop.fs.BareLocalFileSystem` (`0.1.0`) for Windows compatibility without `winutils.exe`, `FileSystemBasedCheckpointFileManager`, Arrow-backed micro-batch merges, `failOnDataLoss=true` default, and `cache-enabled=false` on the Iceberg `HadoopCatalog`.
- **Rationale**: Resolves Windows POSIX-permission failures and Iceberg `CachingCatalog` 30-second stale reads after streaming commits without creating extra containers or corrupting checkpoints.
