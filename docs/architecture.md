# TraceGuard Architecture — Phase 1 MVP

## 1. Design Goals

TraceGuard Phase 1 establishes a modular, local-first Data Observability foundation designed to run comfortably on a 16 GB Windows laptop without external cloud services, paid APIs, or heavy distributed orchestrators.

Core design principles:
1. **Immutability of raw data**: `data/raw/` inputs are never overwritten by pipelines or Chaos Lab fault injectors.
2. **Medallion separation**: Clear boundaries between Bronze (raw preservation), Silver (standardized, validated, deduplicated records), Quarantine (rejected rows with failure reasons), and Gold (aggregated business marts).
3. **Separation of operational metadata and analytical data**: Large datasets live as columnar Parquet files queried via DuckDB; operational run state, quality checks, and incidents live in SQLite with foreign keys and indexes.
4. **Configuration-driven quality enforcement**: Schemas, thresholds, and ranges are declared in `config/quality_rules.yaml` and validated with Pydantic rather than hardcoded inside pipeline logic.

---

## 2. Data Flow Diagram

```text
Synthetic Generator (Faker, deterministic seed)
        |
        v
  data/raw/*.csv  (immutable source inputs)
        |
        +--- [Optional Chaos Lab] ---> data/staging/*_fault_*.csv + fault_evidence_*.json
        |
        v
  Ingestion Pipelines (customers_ingestion, orders_ingestion)
        |
        +---> Bronze Layer (data/bronze/*.parquet)  [source-preserving Parquet]
        |
        v
  DataQualityEngine (8 configurable check categories)
        |
        +--- Invalid/Duplicate Rows ---> data/quarantine/*_quarantine.parquet
        |
        +--- Quality Gate == FAIL ----> Pipeline FAILED + Incident created in SQLite
        |                               (Silver & downstream Gold are protected)
        +--- Quality Gate PASS/WARN --> Silver Layer (data/silver/*.parquet)
                                              |
                                              v
                                  Dependency-Aware Runner
                                  (waits for customers + orders)
                                              |
                                              v
                                  daily_revenue_mart (DuckDB join & aggregation)
                                              |
                                              v
                                  Gold Layer (data/gold/daily_revenue.parquet)
                                              |
                                              v
                    SQLite Metadata (data/metadata/traceguard.db)
                    + Structured JSON Logs (logs/traceguard.log)
                                              |
                                              v
                    Streamlit Data Operations Control Center
```

---

## 3. Storage Layers

| Layer | Directory | Format | Purpose |
| :--- | :--- | :--- | :--- |
| Raw | `data/raw/` | CSV | Immutable synthetic e-commerce inputs (`customers.csv`, `orders.csv`). |
| Staging | `data/staging/` | CSV / JSON | Non-destructive fault-injected inputs and Chaos Lab evidence artifacts. |
| Bronze | `data/bronze/` | Parquet | Exact ingested snapshot preserved in columnar format. |
| Silver | `data/silver/` | Parquet | Cleaned, type-standardized, deduplicated records passing quality checks. |
| Quarantine | `data/quarantine/` | Parquet | Rows failing null, type, range, or uniqueness constraints with `_quarantine_reason`. |
| Gold | `data/gold/` | Parquet | Business-ready `daily_revenue.parquet` aggregated via DuckDB. |
| Metadata | `data/metadata/` | SQLite (`WAL`) | `pipeline_definitions`, `pipeline_runs`, `quality_results`, `incidents`. |

---

## 4. Pipeline Dependency Graph

```text
customers_ingestion ----+
                        +---> daily_revenue_mart
orders_ingestion -------+
```

The dependency-aware runner (`src/traceguard/pipelines/runner.py`) performs a topological sort over `config/pipelines.yaml`, validates against cycles, and blocks `daily_revenue_mart` whenever an upstream pipeline finishes with `FAILED`. Blocked downstream executions are still persisted in SQLite with a `DEPENDENCY_BLOCKED` incident so operators see full impact.

---

## 5. Quality & Monitoring Engines

- **Quality Engine** (`src/traceguard/quality/engine.py`): Executes schema validation, required-column checks, data-type conformance, record count thresholds, null percentage, duplicate percentage, unique identifier checks, and numeric range checks. Computes a SHA-256 schema fingerprint for drift tracking.
- **Monitoring Engine** (`src/traceguard/monitoring/tracker.py`): Tracks `RUNNING` -> `SUCCESS` / `WARNING` / `FAILED` transitions, measures execution duration, logs structured JSON lines to `logs/traceguard.log`, persists check results, and creates `OPEN` incidents with structured evidence whenever a pipeline or quality gate fails.
