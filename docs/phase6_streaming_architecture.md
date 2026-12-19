# TraceGuard Phase 6 — Real-Time Data Streaming, Kafka KRaft Event Processing & Live Observability

## 1. Objective & Architecture

Phase 6 augments TraceGuard's batch pipeline observability, ML anomaly detection, lineage tracking, local AI investigation, and human-approved recovery with an **optional, event-driven streaming layer** powered by local single-node **Apache Kafka in KRaft mode** (`apache/kafka:3.9.1`).

```text
  Phases 1-5 Operational Sources (Pipelines, Quality, ML, Lineage, Recovery)
                                    |
                          [Safe Fail-Open Emitter]
                                    v
             SQLite Transactional Outbox (streaming_outbox)
             (Authoritative Metadata Store; Retains PENDING Offline)
                                    |
                          [OutboxDispatcher]
                                    v
              Local Kafka KRaft Broker (127.0.0.1:9092, Optional)
           +----------------------------------------------------+
           | traceguard.pipeline-events   (key: pipeline_name)  |
           | traceguard.quality-events    (key: pipeline_name)  |
           | traceguard.anomaly-events    (key: pipeline_name)  |
           | traceguard.incident-events   (key: incident_id)    |
           | traceguard.lineage-events    (key: dataset_id)     |
           | traceguard.recovery-events   (key: incident_id)    |
           | traceguard.dlq               (key: event_id)       |
           +----------------------------------------------------+
                                    |
         [TraceGuardKafkaConsumer: Manual Commit + Retry + Deduplication]
                 +------------------+------------------+
                 v                                     v
       [StreamProcessor]                       [DeadLetterService]
  - Event-Time vs Proc-Time Latency        - streaming_dlq + traceguard.dlq
  - Late-Arrival Detection (60 min)        - Blocks invalid/PII replay
  - 1m / 5m / 10m Observational Windows
                 |
                 v
       [EventArchiveService]
  - data/streaming/archive/event_type=<TYPE>/event_date=<YYYY-MM-DD>/*.parquet
  - SQLite Deduplication (archived = 1)
                 |
                 v
    Streamlit Section J — Real-Time Streaming Operations (Offline-Safe)
```

### Core Architectural Guarantees
- **SQLite Remains Source of Truth**: Kafka acts strictly as the real-time event transport layer. Removing or stopping Kafka never loses operational metadata or breaks Phases 1–5.
- **Non-Blocking Execution**: When Kafka is offline, pipeline runs enqueue metadata events to `streaming_outbox` in SQLite without waiting on broker sockets (`broker_probe_timeout_ms: 350`).

---

## 2. Optional Local Kafka KRaft Infrastructure

Configured in [docker-compose.kafka.yml](../docker-compose.kafka.yml) using Docker Compose profile `streaming`:
- **Pinned Image**: `apache/kafka:3.9.1` (no unpinned `:latest` tag; no ZooKeeper container).
- **Localhost Isolation**: Bound explicitly to `127.0.0.1:9092:9092`; `KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP` is never exposed on `0.0.0.0`. Config validation rejects non-localhost `bootstrap_servers`.
- **Resource Controls (16 GB RAM Laptop)**:
  - `KAFKA_HEAP_OPTS: "-Xms256m -Xmx512m"`
  - `mem_limit: 1024m`
  - Persistent named Docker volume `traceguard_kafka_data`.
  - Healthcheck via `/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --list`.

### Windows PowerShell Lifecycle Commands

```powershell
# Start optional single-node Kafka KRaft container
traceguard streaming broker start
# (Equivalent raw command: docker compose -f docker-compose.kafka.yml --profile streaming up -d)

# Check connection, cluster ID, and topics
traceguard streaming broker status

# Initialize TraceGuard topics
traceguard streaming topics init
traceguard streaming topics list

# Stop Kafka KRaft cleanly (named volume preserves broker state)
traceguard streaming broker stop
```

---

## 3. Versioned Event Taxonomy & Strict Privacy Guard

All operational events inherit `TraceGuardEvent` (`event_version = "1.0"`) in `src/traceguard/streaming/models.py`:

- Envelope fields: `event_id` (UUIDv4), `event_type`, `event_version`, `event_timestamp` (UTC ISO-8601), `event_source`, `traceguard_run_id`, `pipeline_name`, `incident_id`, `dataset_id`, `execution_provenance`, `business_data_provenance`, `correlation_id`, `payload`.
- **Supported Event Types (12)**:
  1. `PIPELINE_RUN_STARTED`
  2. `PIPELINE_RUN_COMPLETED`
  3. `PIPELINE_RUN_FAILED`
  4. `QUALITY_CHECK_COMPLETED`
  5. `QUALITY_CHECK_FAILED`
  6. `ANOMALY_DETECTED`
  7. `INCIDENT_CREATED`
  8. `DATASET_VERSION_CREATED`
  9. `RECOVERY_PLAN_APPROVED`
  10. `RECOVERY_EXECUTION_STARTED`
  11. `RECOVERY_EXECUTION_COMPLETED`
  12. `RECOVERY_EXECUTION_FAILED`
- **Metadata-Only / PII Exclusion**: Payload validators strictly reject sensitive business fields (`email`, `customer_name`, `phone`, `phone_number`, `ssn`, `credit_card`, `raw_rows`, `raw_records`, `customer_records`, `order_records`). `SchemaValidationError` blocks malformed envelopes both before outbox enqueueing and before Kafka publish.

---

## 4. Topic Design & Partitioning Keys

Topic specifications live in `config/streaming.yaml`:

| Topic | Partitions | Partition Key | Rationale |
|---|---:|---|---|
| `traceguard.pipeline-events` | 2 | `pipeline_name` | Preserves per-pipeline execution order (`STARTED` -> `COMPLETED`/`FAILED`). |
| `traceguard.quality-events` | 2 | `pipeline_name` | Groups quality evaluations per pipeline partition. |
| `traceguard.anomaly-events` | 2 | `pipeline_name` | Orders ML anomaly signals per pipeline stream. |
| `traceguard.incident-events` | 2 | `incident_id` | Keeps all lifecycle metadata for an incident together. |
| `traceguard.lineage-events` | 2 | `dataset_id` | Orders `DATASET_VERSION_CREATED` transitions per dataset. |
| `traceguard.recovery-events` | 2 | `incident_id` | Preserves `APPROVED` -> `STARTED` -> `COMPLETED`/`FAILED` sequence per incident. |
| `traceguard.dlq` | 1 | `event_id` | Unified dead-letter inspection topic. |

> **Ordering Limitation**: Partition keys preserve relative ordering **within a single partition for matching key values**. Global chronological ordering across multiple partitions or across different topics is **not** guaranteed.

---

## 5. Transactional Outbox & Delivery Semantics

### Outbox Lifecycle (`streaming_outbox`)
When instrumented Phases 1–5 modules emit operational metadata (`emit_traceguard_event`), the event is persisted locally in `streaming_outbox` with status `PENDING`:
- `PENDING` -> `PUBLISHING` -> `PUBLISHED` (with `published_timestamp`)
- Transient/broker failures increment `attempt_count`, preserve the **exact UUID `event_id`**, store `last_error`, and transition to `FAILED` once `max_dispatch_attempts` is exhausted (still retained for auditability rather than dropped).

### Transactional Boundary & Consistency
- Core operational writes (`pipeline_runs`, `quality_results`, `incidents`, `recovery_executions`, etc.) are committed to SQLite first, and outbox rows are enqueued atomically per emission call with fail-open logging so streaming outages never roll back or hang pipeline runs.
- Because Kafka is external to SQLite transactions, there is no distributed 2-phase commit across SQLite and Kafka.
- **Actual Delivery Guarantee**: **At-least-once delivery with idempotent SQLite consumer persistence.**
  - Producer uses `acks: "all"`, `enable.idempotence: true`, bounded retries (`max_retries: 3`), and identical `event_id` headers across attempts.
  - Consumer disables auto-commit (`enable.auto.commit: false`), checks/inserts `event_id` into `streaming_processed_events` (`PRIMARY KEY`), updates window aggregates only for new events, and commits partition offsets manually (`asynchronous=False`) **only after** SQLite persistence succeeds.
  - If a consumer crashes after persisting to SQLite but before committing its offset to Kafka, redelivery hits the SQLite primary-key guard (`is_duplicate=True`) and increments `duplicate_count` without double-counting event metrics.

---

## 6. Dead-Letter Queue (DLQ) & Replay Safety

Messages routed to `DeadLetterService` (`streaming_dlq` table + best-effort `traceguard.dlq` topic):
- Malformed JSON or Pydantic/Schema registry failures (including forbidden PII payload violations).
- Consumer processing exceptions exceeding `max_processing_retries` (`2`).
- **Safe Replay Enforcement**: `replay_dlq_entry(dlq_id)` runs `validate_event_schema` before allowing re-enqueueing into `streaming_outbox`, blocking permanent malformed/PII payloads.

---

## 7. Stream Processing, Late Arrivals & Parquet Archival

- **Event-Time Latency**: Calculated as `processing_timestamp_utc - event_timestamp_utc` in milliseconds.
- **Late Events**: Flagged (`is_late_event = 1`) when lag or watermark advancement exceeds `max_late_arrival_minutes` (`60`), updating the historical event-time bucket (`[1, 5, 10]`-minute tumbling windows in `streaming_window_metrics`) rather than corrupting the current wall-clock bucket.
- **Observational Only**: Tumbling window counters (`pipeline_failure_rate`, `anomaly_count`, `dlq_count`) strictly power observability charts and **never** trigger automated Phase 5 recovery actions.
- **Hive-Partitioned Parquet Archive**: `EventArchiveService` writes deduplicated batches (`snappy`-compressed) into `data/streaming/archive/event_type=<EVENT_TYPE>/event_date=<YYYY-MM-DD>/<batch_id>.parquet`, strips forbidden PII keys defensively, records batch metadata in `streaming_archive_batches`, and marks `archived = 1` in SQLite.

---

## 8. Stream Simulation & CLI Reference

`StreamingSimulator` generates deterministic mixed operational traffic (`PIPELINE_RUN_*`, `QUALITY_CHECK_FAILED`, `ANOMALY_DETECTED`, `INCIDENT_CREATED`, `DATASET_VERSION_CREATED`, `RECOVERY_EXECUTION_COMPLETED`, controlled duplicates, late events, and poison PII DLQ events) explicitly marked `execution_provenance="SIMULATED_TELEMETRY"` and `business_data_provenance="SYNTHETIC_DEMO"`, leaving Phase 1 business datasets untouched.

```powershell
# Simulate stream traffic (works offline via local SQLite loop or live via Kafka)
traceguard streaming simulate --events 50 --rate 50 --seed 42

# Dispatch pending outbox events & consume bounded batch manually
traceguard streaming dispatch --batch-size 100
traceguard streaming consume --group traceguard-observability --max-messages 200

# Inspect outbox, tumbling windows, DLQ, and archive
traceguard streaming outbox --limit 25
traceguard streaming metrics
traceguard streaming dlq
traceguard streaming archive
```

---

## 9. Known Limitations

1. Localhost-only single-node KRaft (`replication_factor=1`) has no multi-broker high availability or failover.
2. Per-key ordering holds only within single topic partitions; cross-partition global ordering is absent.
3. No distributed stream engine (Apache Spark / Flink) runs in Phase 6 — tumbling windows and archival run via lightweight Python/SQLite/PyArrow suitable for a 16 GB laptop.
4. Phase 6 does not introduce Spark/Iceberg ingestion (deferred to Phase 7).
