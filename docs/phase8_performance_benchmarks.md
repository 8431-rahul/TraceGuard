# TraceGuard Phase 8F — Reproducible Performance Benchmarks

**Benchmark Date**: 2026-12-18
**Hardware / Environment**: Single Windows 11 laptop (`16 GB` RAM), CPU-only (`local[2]` Spark JVM, `2 GB` driver memory), local Docker Kafka `3.9.1` KRaft (`1024 MB` limit), local Ollama `qwen3:4b` (executed strictly sequentially after Spark shutdown).
**Reproducibility Script**: `.\.venv\Scripts\python.exe scripts\run_phase8_benchmarks.py`
**Raw JSON Output**: `data/lakehouse/benchmarks/phase8_benchmarks.json`

> **Important Context**: All batch, streaming, Kafka, and AI numbers below reflect **local single-machine execution** on synthetic datasets (`SYNTHETIC_DEMO` / `SIMULATED_TELEMETRY`). They are not multi-node distributed production cluster benchmarks.

---

## 1. Summary Comparison Across Subsystems (A–I)

| Code | Subsystem | Workload | Cold / Init | Median Latency | p95 Latency | Median Throughput | Memory / Disk Notes |
|---|---|---|---|---|---|---|---|
| **A** | DuckDB (`2.0.1`) Batch | `250,000` orders + `25,000` customers -> `60` Gold rows (`3` trials) | `0.1442 s` (1st run) | `0.1134 s` | `0.1162 s` | `2,202,643.17 rows/s` | Output Parquet: `5.47 KB` |
| **B** | Spark (`4.1.4`, `local[2]`) Batch | Same `250,000` orders -> `60` Gold rows (`3` warm trials) | `9.0498 s` JVM init + `13.5015 s` warmup | `2.7115 s` | `3.1485 s` | `88,545.73 rows/s` | Java RSS: `1180.93 MB`; Python RSS: `220.86 MB`; Output: `3.06 KB` |
| **C** | Kafka Live Publishing | `100` valid operational events/trial -> `127.0.0.1:9092` (`3` trials) | `1.6083 s` (trial 1) | `1.1157 s` | `1.6083 s` | `89.63 events/s` | Kafka KRaft container: `508.9 MB` (concurrent w/ Spark test) |
| **D** | Kafka Python Consumer | `100` events/trial -> schema validate + SQLite dedup + window upsert (`3` trials) | `12.6969 s` (trial 1) | `12.3872 s` | `12.6969 s` | `8.07 events/s` | Individual SQLite ACID commit per message |
| **E / F** | Spark Streaming + Iceberg Writes | Live multi-topic Kafka -> Arrow `MERGE INTO` Iceberg (`maxOffsetsPerTrigger=200`) | `9.8948 s` (warm-up `193` rows, `19.51 rows/s`) | `1.6675–2.2221 s` (recent active batches) | `3.0389 s` (`197` rows) | Peak `118.14 input rows/s` (`batch_id=12`) | Java RSS: `1376.61–1511.49 MB`; Python RSS: `215.05–215.19 MB`; Kafka: `440.1–440.4 MB` |
| **G** | Hybrid RAG Retrieval | SQLite FTS5 + NumPy dense embeddings + RRF (`12` docs -> `6` hits, `3` trials) | `10.82 ms` (trial 1) | `9.42 ms` | `10.82 ms` | ~`106 queries/s` | Uses pre-indexed incremental chunk embeddings |
| **H** | Local LLM Generation (`qwen3:4b`) | Sequential post-Spark short prompt (`29` -> `64` tok) + recorded full RAG telemetry | `8.499 s` model load | `14.45 s` (short probe) / `468.85 s` (full RAG `inv-b258e236bb`) | `3680.95 s` (`inv-92aeb2f421`, high RAM load) | `12.58 tok/s` (short CPU eval) / `0.12 tok/s` (heavy loaded run) | Sequential only; never co-run with Spark JVM on `16 GB` RAM |
| **I** | Deterministic Recovery (`REPLAY_FROM_RAW`) | `300` orders (`plan -> dry-run -> approve -> stage -> validate -> reconcile -> promote`, `3` trials) | `4.6518 s` (trial 1) | `4.776 s` | `5.2219 s` | `62.81 orders/s` | Includes backup copy, quality gate, lineage update, & atomic swap |

---

## 2. DuckDB vs Spark `local[2]` Analysis (Honest Findings)

- **Why DuckDB Wins Locally (`0.1134 s` vs `2.7115 s`, ~24.9x faster median)**:
  - On `250,000` synthetic orders (`6.684 MB` on-disk Parquet), DuckDB executes in-process vectorized C++ aggregation directly against Parquet row groups with sub-second cold start (`0.1442 s`).
  - Spark `local[2]` incurs `9.0498 s` JVM initialization + `13.5015 s` cold Catalyst/JIT warmup + Parquet partition shuffle exchanges (`spark.sql.shuffle.partitions=4`), achieving `88,545.73 rows/s` warm median throughput.
- **Architectural Justification**: Spark is used in TraceGuard **not** to beat DuckDB on 250k local rows, but to support ACID Iceberg table snapshots (`VERSION AS OF`), schema evolution, and **Structured Streaming** stateful event-time watermarks (`pipeline_metrics_1m`) from Kafka — capabilities DuckDB alone does not provide as a streaming lakehouse sink.

---

## 3. Streaming, Iceberg Footprint & Disk Growth

- **Storage Sizes Measured (`data/`)**:
  - `orders_250000_seed_42` Parquet benchmark dataset: `6.684 MB`
  - `data/lakehouse/warehouse/` (Bronze, Silver, Gold + Streaming Iceberg tables & snapshots): `2.207 MB`
  - `data/lakehouse/checkpoints/kafka_to_iceberg/`: `0.084 MB`
  - `data/metadata/traceguard.db`: `4.027 MB`
- **Combined Active Memory Peak (Spark Streaming + Kafka KRaft)**:
  - `run4_empty_restart` (`srun-90f4b4b36d8c`): `215.19 MB` (Python) + `1511.49 MB` (Java JVM RSS) + `440.3 MB` (Kafka container) = **`2166.98 MB`** (`~2.12 GB`), leaving ample headroom on `16 GB` RAM when Ollama is inactive.
