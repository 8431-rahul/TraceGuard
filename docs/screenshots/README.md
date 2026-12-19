# TraceGuard Dashboard Screenshots Capture Guide

This directory stores real user-captured UI screenshots from the **TraceGuard Data Operations Control Center** (`.\.venv\Scripts\traceguard.exe dashboard`). **No synthetic or placeholder images are generated or committed by automation.**

## Recommended Captures

Capture PNG screenshots into this directory (`docs/screenshots/`) using the exact filenames below when presenting on GitHub or in a portfolio:

1. `01_overview_and_pipeline_status.png` — **Sections A & B**: Overview KPIs, Gold revenue metrics, and latest pipeline execution statuses.
2. `02_quality_and_chaos_lab.png` — **Sections C, D & E**: Incident table, quality gate results, and Chaos Lab fault simulation controls.
3. `03_ml_governance_and_provenance.png` — **Section F**: Separation of `SIMULATED_TELEMETRY` vs `OBSERVED_LOCAL_EXECUTION`, `ACTIVE`/`ADVISORY_ONLY` calibration metrics, and FPR reports.
4. `04_lineage_graph_and_impact.png` — **Section G**: Interactive dataset/pipeline/column lineage graph, `CONFIRMED_IMPACTED` vs stale `POTENTIALLY_IMPACTED` evidence, and preserved valid version IDs.
5. `05_ai_rag_investigation.png` — **Section H**: Evidence-cited root cause investigation report (`E001`..`E006`) powered by local `qwen3:4b`.
6. `06_intelligent_recovery_center.png` — **Section I**: Dry-run precondition checks, SHA-256 plan hash, explicit confirmation phrase approval, and `VALIDATED` reconciliation history.
7. `07_kafka_streaming_and_outbox.png` — **Section J**: Live KRaft broker health (`127.0.0.1:9092`), 7 topic partitions, outbox status, consumer metrics, and DLQ queue.
8. `08_spark_iceberg_lakehouse.png` — **Sections K & L**: Iceberg Bronze/Silver/Gold/Streaming snapshots, time travel `VERSION AS OF`, DuckDB vs Spark 250k benchmark, and 1-minute event-time watermark metrics.
9. `09_unified_system_health.png` — **Section M**: 14-subsystem live availability matrix (`HEALTHY` / `DEGRADED` / `OFFLINE` / `NOT_CONFIGURED`).
