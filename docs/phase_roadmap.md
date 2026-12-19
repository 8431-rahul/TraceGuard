# TraceGuard Future Development Roadmap

Phase 1 delivers the local foundation, Medallion storage, deterministic data quality checks, Chaos Lab fault injection, SQLite metadata repository, Typer CLI, and Streamlit Control Center. Subsequent phases expand TraceGuard incrementally:

## Phase 2: Machine Learning Anomaly Detection
- Train lightweight statistical and unsupervised ML models (e.g., Isolation Forest, rolling z-score / seasonal baselines) over historical `pipeline_runs` metrics (row volume, null rates, duplicate rates, daily revenue).
- Replace static-only volume/metric thresholds with adaptive anomaly scoring and confidence intervals.

## Phase 3: Data Lineage and Impact Analysis
- Track column-level and dataset-level lineage edges across Raw, Bronze, Silver, and Gold assets.
- Compute downstream blast radius automatically when an upstream schema drift or ingestion failure occurs.

## Phase 4: AI Root Cause Analysis with Local RAG and Optional Ollama
- Index historical incidents, quality failures, logs, and architecture runbooks in a local vector store.
- Provide explainable root-cause hypotheses and remediation suggestions using local open-weight models via optional Ollama integration.

## Phase 5: Intelligent Recovery and Historical Replay
- Implement automated quarantine inspection, schema-evolution proposals, and safe historical backfill/replay from Bronze into Silver and Gold.

## Phase 6: Kafka and Real-Time Pipeline Monitoring
- Add streaming event ingestion and near-real-time freshness, lag, and throughput observability over Kafka topics.

## Phase 7: Spark, MinIO, and Apache Iceberg
- Scale batch transformations to PySpark, object storage on local MinIO (S3-compatible), and ACID lakehouse time-travel tables using Apache Iceberg.

## Phase 8: Airflow, dbt, and Production-Style Orchestration
- Integrate Airflow DAG orchestration and dbt SQL models/tests while feeding observability hooks back into TraceGuard's metadata plane.

## Phase 9: Docker Compose Integration, Advanced Testing, and Final Documentation
- Package the full multi-service platform in Docker Compose (WSL2 compatible) with end-to-end chaos suites, load tests, and production deployment guides.
