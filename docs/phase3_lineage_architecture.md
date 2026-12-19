# TraceGuard Phase 3 — Data Lineage Architecture & Impact Analysis

Phase 3 extends TraceGuard with dataset-level, pipeline-level, version-aware, and column-level data lineage plus downstream impact analysis backed by SQLite, PyArrow metadata inspection, and local OpenLineage-compatible JSON events.

---

## 1. Lineage Architecture

TraceGuard models data flow as a bipartite directed graph connecting two primary entity types (`DATASET` and `PIPELINE`) alongside column transformation mappings:

```text
raw.customers ──[CONSUMES]──> [customers_ingestion] ──[PRODUCES]────> bronze.customers
                                        │           ──[PRODUCES]────> silver.customers ──┐
                                        └───────────[QUARANTINES]──> quarantine.customers │
                                                                                          ├──[CONSUMES]──> [daily_revenue_mart] ──[PRODUCES]──> gold.daily_revenue
raw.orders ─────[CONSUMES]──> [orders_ingestion]    ──[PRODUCES]────> bronze.orders       │
                                        │           ──[PRODUCES]────> silver.orders ──────┘
                                        └───────────[QUARANTINES]──> quarantine.orders
```

Every node and edge separates **declared configuration** (`DECLARED` from `config/lineage.yaml`) from **runtime observations** (`OBSERVED`, merged to `DECLARED_AND_OBSERVED` upon actual execution).

---

## 2. Dataset Discovery & Registration

`DatasetRegistry` (`src/traceguard/lineage/registry.py`) scans:

1. Explicit dataset declarations in `config/lineage.yaml`.
2. Pipeline source/bronze/silver/quarantine/gold paths in `config/pipelines.yaml`.
3. Existing files across `data/raw/`, `data/bronze/`, `data/silver/`, `data/quarantine/`, and `data/gold/` (plus optional `data/staging/`).

**Key safeguards:**
- **Lightweight Inspection**: Uses `pyarrow.parquet.ParquetFile` schema and metadata (`num_rows`) for Parquet files and sampled header reads (`nrows=100`) plus buffered line counting for CSVs rather than loading entire datasets into DataFrames.
- **Duplicate Prevention**: Normalizes file paths to project-relative POSIX canonical paths (`canonical_path` unique constraint) with deterministic dataset IDs (`raw.orders`, `silver.orders`, `gold.daily_revenue`, etc.).
- **Schema Change Detection**: Computes a deterministic SHA-256 fingerprint (`schema_fingerprint`) over sorted column names and types and records schema changes whenever an existing dataset's fingerprint changes.

---

## 3. Static Dependencies (`config/lineage.yaml`)

`config/lineage.yaml` declares known datasets, pipeline inputs/outputs/quarantine sinks, pipeline dependencies, and code-verified column mappings. During startup (`load_config`), Pydantic (`LineageFileConfig`) validates that:
- Every pipeline input/output/quarantine reference exists in `datasets`.
- Every upstream pipeline dependency and column mapping references valid pipelines and datasets without self-loops.
- Pipeline names in `config/lineage.yaml` match configured pipelines in `config/pipelines.yaml`.

---

## 4. Runtime Lineage & Pipeline Instrumentation

`LineageService` (`src/traceguard/lineage/service.py`) hooks `run_all_pipelines` and individual pipeline runs (`customers_ingestion`, `orders_ingestion`, `daily_revenue_mart`):

- Captures `lineage_pipeline_runs`, `lineage_inputs`, and `lineage_outputs`.
- Preserves exact input `dataset_version_id` links (or marks `is_staged_override=1` when Chaos Lab stages a fault CSV into `data/staging/`).
- Records `FAILED` and `DEPENDENCY_BLOCKED` runs alongside their input dependencies and error messages.

---

## 5. Column-Level Lineage

`ColumnLineageService` (`src/traceguard/lineage/column_lineage.py`) maintains source-to-target mappings in `lineage_column_mappings` with transformation types: `DIRECT_COPY`, `RENAME`, `CAST`, `FILTER`, `AGGREGATION`, `DERIVED`, `JOIN`, and `UNKNOWN`.

- **Code-Verified Mappings**: Derived directly from `pipelines/*.py`, `quality/engine.py`, and `storage/parquet_io.py` (for example, `silver.orders.transaction_amount -> gold.daily_revenue.daily_revenue` via `AGGREGATION` and `silver.orders.customer_id + silver.customers.customer_id -> gold.daily_revenue.total_customers` via `JOIN` + `AGGREGATION`).
- **Unknown Fallback**: Unexpected runtime columns (such as schema-drift columns appearing in Bronze) are recorded with `transformation_type = UNKNOWN` rather than fabricating unverified transformations.
- Supports one-to-many, many-to-one, and multi-hop column tracing.

---

## 6. Dataset Versioning

Every runtime output produces an immutable `lineage_dataset_versions` entry containing:
- `dataset_version_id`, `producing_pipeline`, `producing_run_id`, `record_count`, `schema_fingerprint`, chunked SHA-256 `content_fingerprint`, and `version_status` (`VALID`, `INVALID`, `PARTIAL`, `QUARANTINED`).
- **Previous Valid Version Preservation**: When a quality check fails (`CheckStatus.FAIL`), Silver/Gold outputs are withheld rather than overwritten, while a fault-tainted Bronze write is labeled `INVALID` (`quarantine.*` is labeled `QUARANTINED`). Queries like `get_latest_valid_version` and `get_version_at_or_before` always preserve prior valid historical versions.

---

## 7. Graph Traversal Engine

`LineageGraph` (`src/traceguard/lineage/graph.py`) uses pure-Python forward and reverse adjacency lists (no Neo4j or external graph database) supporting:
- Upstream & downstream BFS traversal (`upstream()`, `downstream()`, `upstream_datasets()`, `downstream_datasets()`).
- Direct vs transitive dependency depths.
- Acyclic human-readable path finding (`find_paths()`).
- Cycle detection (`detect_cycles()`) via 3-color DFS diagnostics.
- Isolated dataset reporting (`isolated_datasets()`).
- Filtered subgraphs and complete JSON graph export (`export_dict()`).

---

## 8. Impact Calculation & Classification

`ImpactAnalyzer` (`src/traceguard/lineage/impact_analyzer.py`) accepts a dataset ID, pipeline name, run ID, incident ID, or column ID (`<dataset_id>:<column_name>`) and computes direct downstream datasets, transitive downstream datasets, affected pipelines, affected business outputs, affected columns, dependency paths, and max impact depth.

Each downstream asset separates operational execution status (`PIPELINE_FAILED`, `DEPENDENCY_BLOCKED`, `OUTPUT_NOT_REFRESHED`, `OPERATIONAL_NORMAL`), dataset version validity (`VALID`, `INVALID`, `PARTIAL`, `QUARANTINED`), staleness/preserved valid version tracking, and evidence-backed data impact classification:
- `CONFIRMED_IMPACTED`: Downstream asset has concrete failure evidence (an `INVALID`, `QUARANTINED`, or `PARTIAL` dataset version, or failed quality validation checks on a direct run). Upstream failure or `DEPENDENCY_BLOCKED` alone never triggers `CONFIRMED_IMPACTED`.
- `VALIDATED_RECOVERED`: A subsequent `SUCCESS` execution passed quality validation (`0` failed checks) and emitted a new `VALID` dataset version after the incident.
- `POTENTIALLY_IMPACTED`: Connected downstream dependency, `DEPENDENCY_BLOCKED` pipeline, or `OUTPUT_NOT_REFRESHED` stale dataset preserving its earlier `VALID` version without proven data corruption.
- `UNKNOWN_IMPACT`: Dependency edge origin lacks verification.

See [docs/phase3_1_lineage_hardening.md](phase3_1_lineage_hardening.md) for detailed Phase 3.1 classification rules.

---

## 9. Incident Integration

Whenever pipeline runs or discovery link incidents, `associate_incident_with_impact()` writes idempotent records to `lineage_impact_snapshots` and `lineage_incident_impacts` using point-in-time `get_version_at_or_before` lookups. Existing `incidents` rows, descriptions, and statuses are never modified or duplicated.

---

## 10. Provenance Handling

All `lineage_datasets`, `lineage_pipeline_runs`, `lineage_dataset_versions`, `lineage_impact_snapshots`, and `lineage_incident_impacts` records preserve TraceGuard Phase 2.2 two-axis provenance (`execution_provenance` such as `OBSERVED_LOCAL_EXECUTION` alongside `business_data_provenance` such as `SYNTHETIC_DEMO`).

---

## 11. OpenLineage-Compatible Events

`OpenLineageEmitter` (`src/traceguard/lineage/openlineage.py`) writes local `START`, `COMPLETE`, and `FAIL` JSON files to `data/metadata/lineage_events/` using deterministic UUIDv5 run IDs (`uuid5` over TraceGuard `run_id`), `job.namespace="traceguard"`, `inputs`/`outputs` with `SchemaDatasetFacet` (`1-1-1`), `OutputStatisticsOutputDatasetFacet` (`1-0-2`), and snake-case custom facets `traceguard_metadata` and `traceguard_version` carrying mandatory `_producer` and versioned OpenLineage `2-0-2` `_schemaURL` fields.

**Compatibility Scope**: Every emitted event is validated offline prior to disk write against `src/traceguard/lineage/schemas/openlineage_2_0_2.json` via `jsonschema` (`Draft202012Validator`), confirming core OpenLineage `RunEvent` (`2-0-2`) and facet conformance locally without running a remote Marquez server or requiring network access.

---

## 12. Known Limitations

- Static mappings cover the implemented Phase 1 e-commerce pipelines; external ad-hoc scripts modifying files outside `run_all_pipelines` appear only after `traceguard lineage discover` (initially as isolated datasets until wired via config or runtime instrumentation).
- Staged fault overrides during Chaos Lab executions record `is_staged_override=1` on `lineage_inputs` referencing the staged CSV while preserving canonical `raw.*` registration paths.
- Automated root-cause RAG narration and automated replay/recovery remain out of scope until Phases 4 and 5.
