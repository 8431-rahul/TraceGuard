# TraceGuard — Technical Demonstration Script (15-Step Interview Walkthrough)

**Target Audience**: Senior / Staff Data Engineering, Data Platform, Streaming, & Data Reliability interviewers
**Environment**: Local Windows 11 (`16 GB` RAM, zero cloud services), sequential Spark vs Ollama scheduling

---

## Pre-Demo Verification (1 Minute)

```powershell
.\scripts\check_environment.ps1
.\scripts\start_traceguard_streaming.ps1
.\.venv\Scripts\traceguard.exe health
```

---

## 15-Step Engineering Narrative

### Step 1 — Architecture & Layered Guarantees
Explain why TraceGuard keeps **SQLite (WAL + FTS5)** as its operational metadata backbone alongside **DuckDB**, **Parquet/Iceberg (`HadoopCatalog`)**, **Kafka KRaft**, and **localhost Ollama**: enterprise reliability requires transactional lineage, outbox persistence, and human-approved recovery rather than loosely coupled scripts.

### Step 2 — Batch Processing (Bronze → Silver → Gold + Quarantine)
```powershell
.\.venv\Scripts\traceguard.exe init-demo-data
.\.venv\Scripts\traceguard.exe run-all
```
Point out immutable raw CSVs, Bronze source preservation, Silver type standardization & quarantine splitting, and DuckDB Gold aggregation (`daily_revenue.parquet`).

### Step 3 — Transactional Outbox & Kafka Event Publishing
```powershell
.\.venv\Scripts\traceguard.exe streaming status
.\.venv\Scripts\traceguard.exe streaming dispatch
```
Highlight the fail-open transactional SQLite outbox (`streaming_outbox`): pipeline runs never fail just because Kafka is offline, and outbox rows drain idempotently (`acks=all`) once the broker (`127.0.0.1:9092`) is online.

### Step 4 — Spark Structured Streaming (Kafka → Iceberg)
```powershell
.\.venv\Scripts\traceguard.exe spark streaming validate
.\.venv\Scripts\traceguard.exe spark streaming test --events 100
```
Show multi-topic subscription (6 operational topics, `traceguard.dlq` excluded), `failOnDataLoss=true` protection, `BareLocalFileSystem 0.1.0` on Windows, Arrow-backed `MERGE INTO` deduplication, DLQ rejection routing, and `1m` tumbling window watermark state.

### Step 5 — Apache Iceberg Snapshots & Time Travel
```powershell
.\.venv\Scripts\traceguard.exe spark streaming snapshots --table streaming.operational_events --limit 5
.\.venv\Scripts\traceguard.exe spark snapshots --table gold.daily_revenue
```
Show snapshot IDs, manifest statistics, and `VERSION AS OF` historical comparison.

### Step 6 — ML Anomaly Detection & Provenance Governance
```powershell
.\.venv\Scripts\traceguard.exe ml eval-summary
```
Explain **strict provenance separation** (`SIMULATED_TELEMETRY` vs `OBSERVED_LOCAL_EXECUTION`, `SYNTHETIC_DEMO` business data), separate operational vs business models, and `ACTIVE` vs `ADVISORY_ONLY` false-positive governance.

### Step 7 — Dataset & Column Lineage Graph
Launch Dashboard (`.\.venv\Scripts\traceguard.exe dashboard`) and open **Section G**: show raw CSV → Bronze → Silver → Gold edges, column lineage, and locally schema-validated OpenLineage `2.0.2` RunEvents (`traceguard_metadata` custom facet).

### Step 8 — Downstream Impact Analysis (Fault Injection)
```powershell
.\.venv\Scripts\traceguard.exe inject-fault duplicate_burst --target orders_ingestion
```
Refresh Dashboard **Sections C & G**: demonstrate the distinction between operational failure (`PIPELINE_FAILED` / `DEPENDENCY_BLOCKED`), stale downstream risk (`POTENTIALLY_IMPACTED`), confirmed corruption (`CONFIRMED_IMPACTED`), and preserved prior `VALID` versions.

### Step 9 — Local RAG Root-Cause Investigation (Post-Spark)
Verify `ActiveJVM=False` (`traceguard health`) so Spark JVM RAM (`~1.5 GB`) is released before loading Ollama `qwen3:4b`:
```powershell
.\.venv\Scripts\traceguard.exe ai investigate <incident-id>
```
Show **Section H**: FTS5 + dense NumPy RRF retrieval (`~9.4 ms`), PII redaction & prompt-injection filtering, zero raw customer/order rows in the RAG index, and deterministic citation verification (`E001`..`E006`).

### Step 10 — Recovery Plan Generation (AI Advisory vs Deterministic Engine)
```powershell
.\.venv\Scripts\traceguard.exe recovery plan <incident-id> --action REPLAY_FROM_RAW --pipeline orders_ingestion
```
Highlight that AI cannot execute SQL, shell commands, or overwrites; only allowlisted deterministic `RecoveryAction`s compile an immutable SHA-256 hashed plan.

### Step 11 — Dry-Run Precondition Validation
```powershell
.\.venv\Scripts\traceguard.exe recovery dry-run <plan-id>
```
Show `DRY_RUN_ONLY` checks verifying fingerprints, backup targets, and downstream topological replay order without mutating active files.

### Step 12 — Human-Approved Gate
```powershell
.\.venv\Scripts\traceguard.exe recovery approve <plan-id> --operator demo_lead --phrase "APPROVE PLAN <plan-id>"
```
Show plan-hash verification, single-use consumption, and expiration rejection (`TTL`).

### Step 13 — Isolated Staging, Backup Vaulting & Atomic Recovery Execution
```powershell
.\.venv\Scripts\traceguard.exe recovery execute <plan-id> --operator demo_lead
```
Point out backup vaulting (`data/recovery/backups/`), isolated staging replay, `DataQualityEngine` gating, and atomic `os.replace` promotion.

### Step 14 — Output Reconciliation & Validated Recovery
Show **Section G & I**: reconciled metrics (`VALIDATED`), incremented `VALID` dataset version, and transition to `VALIDATED_RECOVERED`.

### Step 15 — Unified Health & Local Benchmark Interpretation
Show **Section M** (14 healthy checks) and **Section K / `docs/phase8_performance_benchmarks.md`**:
- **Why DuckDB beats Spark locally (`0.1134 s` vs `2.7115 s` on `250,000` orders)**: DuckDB runs vectorized in-process C++ without JVM initialization (`9.05 s`), Catalyst planning, shuffle barriers, or Spark serialization overhead. Spark is justified for Iceberg ACID snapshots/time-travel and Kafka Structured Streaming stateful watermarks.
- **Batch vs Streaming**: Batch optimizes full deterministic Silver/Gold refreshes and historical backfill replays; Structured Streaming optimizes continuous low-latency micro-batches (`~1.67–2.22 s`, up to `118.14 input rows/s`) with exact checkpointed Kafka offsets and event-time windowing.
- **Remaining Limitations**: Local `local[2]` JVM (not a multi-node YARN/K8s cluster), local unauthenticated operator confirmation labels (`identity_authenticated=False`), and sequential scheduling between Spark JVM and Qwen3 4B on `16 GB` RAM.
