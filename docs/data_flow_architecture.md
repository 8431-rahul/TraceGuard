# TraceGuard — Data Flow Architecture

This document traces data, metadata, streaming events, and recovery artifacts through TraceGuard.

```mermaid
flowchart LR
    Raw["Raw CSVs (data/raw/*.csv)"] -->|customers & orders| Bronze["Bronze Parquet / Iceberg"]
    Bronze -->|Type Standardization + Quarantine Split| Silver["Silver Parquet / Iceberg + Quarantine"]
    Silver -->|Topological Aggregation| Gold["Gold Parquet (DuckDB) & Iceberg (months(order_date))"]

    Bronze & Silver & Gold -->|Metrics, Quality, Versions| SQLite[("SQLite (traceguard.db)")]
    SQLite -->|OpenLineage JSON| OL["data/metadata/lineage_events/*.json"]

    SQLite -->|Same-Tx Insert| Outbox["streaming_outbox"]
    Outbox -->|OutboxDispatcher| Kafka["Kafka Topics (6 operational + DLQ)"]
    Kafka -->|Python Consumer| Archive["data/streaming/archive/*.parquet"]
    Kafka -->|Spark Structured Streaming| OpIceberg["Iceberg: streaming.operational_events"]
    Kafka -->|Malformed / Unsupported Schema| RejIceberg["Iceberg: streaming.rejected_events"]
    Kafka -->|1m Tumbling Window + Watermark| MetIceberg["Iceberg: streaming.pipeline_metrics_1m"]

    SQLite -->|Redacted Operational Evidence| RAG["Hybrid Retriever (FTS5 + Dense Vector RRF)"]
    RAG -->|Read-Only Context| Ollama["Local Qwen3:4b"]
    Ollama -.->|Advisory Recommendation| Recovery["Dry-Run -> Human Approval -> Staged Replay -> Atomic Swap"]
    Recovery -->|Atomic os.replace| Silver
```

---

## 1. Batch Storage Layers

1. **Bronze (`data/bronze/`, `traceguard.bronze.*`)**: Source-preserving ingestion with provenance columns (`execution_provenance`, `business_data_provenance`, `ingested_at`). Raw CSVs are never silently mutated.
2. **Silver (`data/silver/`, `traceguard.silver.*`)**: Validated, deduplicated records; invalid rows are split cleanly to `data/quarantine/` or Iceberg quarantine Parquet without blocking auditability.
3. **Gold (`data/gold/`, `traceguard.gold.daily_revenue`)**: Daily revenue, transaction counts, AOV, and distinct customer counts reconciled between DuckDB and Spark (`max_revenue_diff = 0.0`).

---

## 2. Streaming & Lakehouse Event Flow

1. Pipelines, quality checks, incidents, lineage, and recovery emit schema-validated `TraceGuardEvent` payloads atomically into `streaming_outbox`.
2. `OutboxDispatcher` publishes pending events idempotently (`acks=all`) to 6 Kafka topics partitioned by entity key (`pipeline_name`, `incident_id`, `dataset_id`).
3. Spark Structured Streaming (`local[2]`, `failOnDataLoss=true`, `maxOffsetsPerTrigger=200`) subscribes exclusively to the 6 operational topics (`traceguard.dlq` excluded):
   - Valid records merge idempotently on `event_id` into `traceguard.streaming.operational_events`.
   - Malformed JSON, missing required fields, or unsupported `event_version` route with PII-redacted excerpts to `traceguard.streaming.rejected_events`.
   - Event-time `1m` tumbling windows with `10m` watermark finalize into `traceguard.streaming.pipeline_metrics_1m` (`days(window_start)`).
