# TraceGuard Phase 6.1 — Live Kafka Integration, End-to-End Validation & Streaming Reliability

## 1. Executive Summary & Separation of Evidence

Phase 6.1 executed full live integration validation against a real local single-node **Apache Kafka KRaft (`apache/kafka:3.9.1`)** broker on Windows 11 + Docker Desktop + WSL2 while keeping pre-existing local Docker resources (`css_ams_web`, `css_ams_db`, stopped containers, and pre-existing volumes) completely untouched.

This report strictly separates three test modalities:
- **Mocked Unit & Failure Injection Tests (`tests/test_phase6_streaming.py`)**: Simulated Kafka clients testing offline outbox buffering, retry identity, crash-before-commit redelivery, handler failures, DB migrations, CLI offline behavior, and SQLite transaction rollback.
- **Simulated Event Stream Generation (`StreamingSimulator`)**: Deterministic synthetic operational event generation clearly badged `SIMULATED_TELEMETRY` + `SYNTHETIC_DEMO` without altering Phase 1 customer/order tables.
- **Live Kafka KRaft Round-Trip Validation (`live_kafka_validation.py` + `test_optional_live_kafka_kraft_end_to_end`)**: Real TCP/Kafka protocol produce, consume, offset commits, live broker stop/restart outage recovery, duplicate redelivery, live DLQ routing, Parquet archival, and Streamlit Section J live vs offline checks against `127.0.0.1:9092`.

---

## 2. Docker Resource Isolation & KRaft Broker Details

- **Compose Project Isolation**: `-p traceguard-kafka` with [docker-compose.kafka.yml](../docker-compose.kafka.yml), isolated bridge network `traceguard_kafka_net`, and persistent named volume `traceguard_kafka_data`. Removed generic container naming so Compose assigns project-scoped `traceguard-kafka-kafka-1`.
- **Reliability Fix Found & Applied (`stop` with `--profile streaming`)**: Initial live outage testing revealed that `docker compose -p traceguard-kafka -f docker-compose.kafka.yml stop` without `--profile streaming` exited 0 while skipping the profiled `kafka` service. Updated `StreamingService.stop_broker()` and Compose usage docs to require `--profile streaming -p traceguard-kafka stop`, preserving `traceguard_kafka_data` and all unrelated containers.
- **Verified Container Spec (`docker inspect traceguard-kafka-kafka-1`)**:
  - Image: `apache/kafka:3.9.1` (JDK `21.0.7+6`)
  - Health State: `healthy` (topic probe `/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --list`)
  - KRaft Active: `KAFKA_PROCESS_ROLES=broker,controller`, `CLUSTER_ID=TG-KRaft-Cluster-01-Local`, `KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:29093` (no ZooKeeper)
  - Localhost Listener: `127.0.0.1:9092->9092/tcp` with `KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:9092`
  - Bounded Memory: Container limit `1,073,741,824` bytes (`1024m`), JVM `KAFKA_HEAP_OPTS=-Xms256m -Xmx512m`
- **Existing Resource Protection Confirmed**:
  - `css_ams_web` (`0.0.0.0:8080->80/tcp`) and `css_ams_db` (`0.0.0.0:5432->5432/tcp`, `healthy`) remained continuously running and untouched across broker startup, stop/outage, and restart.
  - All 5 pre-existing exited containers (`clever_poincare`, `nervous_shockley`, `sweet_bhabha`, `magical_colden`, `amazing_tesla`) and all pre-existing Docker volumes (`css_ams_pg_data`, `css_ams_ais_uploads`, and anonymous volumes) remained present and unmodified.

---

## 3. Topic Validation (`kafka-topics.sh --describe`)

All 7 configured topics were initialized cleanly with `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` and verified `ACTIVE_ON_BROKER`:

| Topic | Partition Count | Replication Factor | Partition Key | Leader / ISR |
|---|---:|---:|---|---|
| `traceguard.pipeline-events` | 2 | 1 | `pipeline_name` | `1` / `1` |
| `traceguard.quality-events` | 2 | 1 | `pipeline_name` | `1` / `1` |
| `traceguard.anomaly-events` | 2 | 1 | `pipeline_name` | `1` / `1` |
| `traceguard.incident-events` | 2 | 1 | `incident_id` | `1` / `1` |
| `traceguard.lineage-events` | 2 | 1 | `dataset_id` | `1` / `1` |
| `traceguard.recovery-events` | 2 | 1 | `incident_id` | `1` / `1` |
| `traceguard.dlq` | 1 | 1 | `event_id` | `1` / `1` |

---

## 4. Live Producer-to-Consumer Round Trip (1,000 Events)

Executed against live `traceguard-kafka-kafka-1` across all 12 `EventType` schemas (including `20` deliberately backdated late events set `90` minutes in the past, exceeding `max_late_arrival_minutes=60`):

| Metric | Measured Live Value |
|---|---:|
| Events Generated & Validated (all 12 types) | `1,000` (`26.067s` incl. outbox insert) |
| Outbox Events Dispatched & Published to Kafka | `1,000` (`0` failed, `0` retries) |
| Producer Publish Wall Time & Throughput | `72.944s` (`13.71 events/sec`, per-msg sync `flush()`) |
| Consumer Group | `tg-p61-live-cf2e36d2` |
| Total Kafka Messages Polled (incl. `2,015` prior topic msgs) | `3,015` |
| Unique Consumed Events Persisted in SQLite | `3,000` |
| Generated `event_id`s Matched End-to-End | `1,000 / 1,000` (`100%`) |
| Duplicate Redeliveries Seen on Poll | `10` |
| Consumer Wall Time & Measured Throughput | `136.488s` (`22.05 events/sec`) |
| Outbox State After Dispatch | `total=1,000`, `pending=0`, `published=1,000`, `failed=0` |
| Late-Arriving Events Detected (`is_late_event=1`) | `20 / 20` (`100%`) |
| Tumbling Window Buckets Populated | `28` (`1m`), `25` (`5m`), `17` (`10m`) |

### Latency & Throughput Distinction
- **Consumer Throughput (`22.05 events/sec`, `~45 ms/msg`)** reflects actual broker poll -> schema check -> single-transaction SQLite `streaming_processed_events` + 6 window bucket updates -> manual offset commits. (Prior to Phase 6.1 reliability tuning, 7 separate SQLite commits + per-message sync `OffsetCommit` throttled consumption significantly slower; batching processed+window writes into one SQLite transaction and using async per-message + final synchronous batch commit resolved the bottleneck.)
- **Producer Throughput (`13.71 events/sec`)** reflects synchronous per-message `Producer.flush()` plus two outbox status transitions (`PUBLISHING` -> `PUBLISHED`) per event.
- **Event-Arrival vs Processing Latency (`on_time_latency_ms`)**: Measured `min = 105,908.19 ms`, `median = 168,655.42 ms`, `avg = 167,967.15 ms`, `p95 = 225,431.09 ms`, `max = 227,326.20 ms` because event timestamps were stamped before sequential outbox enqueueing (`26s`), per-message publishing (`73s`), and reading behind pre-existing topic offsets.

---

## 5. Real Kafka Outage & Recovery Test

Performed a genuine container stop/restart cycle against `traceguard-kafka-kafka-1`:

1. **Broker Stopped**: Executed `docker compose --profile streaming -p traceguard-kafka -f docker-compose.kafka.yml stop` from `<repo-root>`. `is_broker_reachable()` immediately reported `False`. `css_ams_web` and `css_ams_db` remained continuously `Up`.
2. **Pipelines During Outage**: Ran full Phase 1–3 pipeline batch (`customers_ingestion`, `orders_ingestion`, `daily_revenue_mart`): all `3 / 3` succeeded (`SUCCESS`) in `4.179s`.
3. **Non-Blocking Outbox Retention**:
   - `OutboxDispatcher.dispatch_outbox()` returned immediately in `0.358s` with `broker_available=False`.
   - Exact outbox counts before recovery: `total=14`, `pending=14`, `published=0`, `failed=0`.
   - Zero events were lost or discarded.
4. **Broker Restart & Recovery**:
   - Executed `docker compose --profile streaming -p traceguard-kafka -f docker-compose.kafka.yml up -d` from `<repo-root>` and waited for health status `healthy`.
   - `OutboxDispatcher.dispatch_outbox()` published `14 / 14` events (`0` failed); `after_recovery_outbox`: `total=14`, `pending=0`, `published=14`, `failed=0`.
   - Live consumer persisted all `14 / 14` original `event_id`s (`3,014` total topic events persisted cleanly without loss).

---

## 6. Duplicate Delivery & Idempotency

- **Delivery Guarantee**: **At-least-once delivery with idempotent SQLite persistence** (not claimed as distributed Kafka-SQLite exactly-once transactions).
- **Measured Result**: Re-published `10` previously consumed `event_id`s directly to live Kafka preserving identical `event_id`s. Consuming with the same group (`tg-p61-live-cf2e36d2`) polled `10` messages -> `consumer_new_processed = 0`, `consumer_duplicate_count = 10`, and `streaming_processed_events` retained strictly `10` unique SQLite rows (`1` per `event_id`) with offsets committed cleanly.

---

## 7. Dead-Letter Queue Validation (Live Kafka)

Injected `5` invalid/malformed test messages directly onto live `traceguard.pipeline-events`:
1. Invalid event type (`"NOT_A_VALID_TYPE"`)
2. Unsupported event version (`"9.9"`)
3. Missing required payload fields (`PIPELINE_RUN_COMPLETED` missing `records_read`, `records_written`)
4. Malformed JSON (`"{broken-json-unclosed"`)
5. Forbidden PII payload field (`{"pipeline_name": "orders_ingestion", "email": "pii@example.com"}`)

**Observed Results**:
- All `5 / 5` freshly injected messages were caught by consumer validation and routed (`consumer_dlq_routed = 5`; `10` total rows in `streaming_dlq` including `5` prior topic poison messages, and `15` total messages observed on live `traceguard.dlq` across prior test runs).
- Stored DLQ attributes verified: `original_topic`, recoverable `event_id`, `raw_event`, `failure_reason`, `attempt_count`, `created_timestamp`, `dlq_published_to_kafka = 1`.
- Replay safety guard (`replay_dlq_entry`) strictly blocked `10 / 10` permanent malformed/PII DLQ records (`validate_before_replay` raised exceptions without re-enqueueing).

---

## 8. Parquet Event Archive Validation

- **First Archive Pass**: Archived `3,000` consumed events across `12` Hive-partitioned Parquet files (`data/streaming/archive/event_type=<TYPE>/event_date=2026-12-14/*.parquet`) — `1` compacted batch file per event type (avoiding excessive small files).
- **Second Archive Pass**: Returned `NO_PENDING_EVENTS` (`0` written; SQLite `archived = 1` prevented duplication).
- **File Inspection**: `pyarrow.parquet` verified `SNAPPY` compression across all files, `3,000` Parquet rows == `3,000` unique archived `event_id`s == `3,000` unique consumed `event_id`s (`100%` match), all `12` `EventType` partitions represented, and provenance (`SIMULATED_TELEMETRY`) preserved.

---

## 9. Transactional Outbox Boundary Audit & Improvement

Inspecting the Phase 6 persistence boundary revealed two distinct paths:

1. **Critical Pipeline Lifecycle Path (`PipelineMonitor` — Upgraded to True Single-Transaction ACID Atomicity in Phase 6.1)**:
   - Previously, `MetadataRepository` opened separate `sqlite_connection()` commits for `create_pipeline_run`, `record_quality_results`, `complete_pipeline_run`, and `create_incident`, followed by a separate connection inside `emit_traceguard_event`. A crash between SQLite metadata commit and outbox insert could drop an operational event.
   - **Phase 6.1 Fix**: Added optional `conn: sqlite3.Connection | None = None` support to `MetadataRepository` (`repository.py`), `insert_outbox_row()` (`outbox.py`), and `emit_traceguard_event()` (`service.py`), wrapping `PipelineMonitor.start_run`, `finish_with_quality_report`, `fail_run`, and `_open_incident` in a **single shared SQLite transaction**. An injected mid-transaction exception (`test_pipeline_monitor_atomic_outbox_transaction_rollback`) rolls back **both** `pipeline_runs`/`incidents` and `streaming_outbox` atomically without nested connection locks.
2. **Consumer Event + Window Aggregation (`StreamProcessor` — Upgraded to Single-Transaction Atomicity)**:
   - `record_processed_event_if_new()` and all `[1, 5, 10]`-minute `upsert_window_increment()` updates now share one SQLite transaction inside `StreamProcessor.process_event()`.
3. **Remaining Post-Commit Fail-Open Boundaries (Explicit Limitation)**:
   - `AnomalyScoringService`, `LineageService`, `ApprovalManager`, and `RecoveryExecutor` commit their domain SQLite writes first and call `emit_traceguard_event` immediately afterward in fail-open mode. A process crash right after domain commit before `streaming_outbox` insert remains a tiny unemitted-event crash window so streaming unavailability can never abort anomaly, lineage, or atomic recovery promotion transactions.

---

## 10. Dashboard Online vs Offline Validation (`AppTest`)

- **With Kafka ONLINE**: Live `load_dashboard_snapshot()` + `AppTest` on `src/traceguard/dashboard/app.py` rendered with `0` exceptions, showing `Kafka Broker = "ONLINE"`, `Cluster ID = "TG-KRaft-Cluster-01-Local"`, and all `7` topics `ACTIVE_ON_BROKER`.
- **During Real Broker Stop (`OFFLINE`)**: Refreshing `AppTest` immediately switched `Kafka Broker` metric cleanly to `"OFFLINE"` (zero stale `ONLINE` cache) while Sections A–I stayed completely operational (`0` exceptions).

---

## 11. Test Suite & Lint Results (Post-Final-Edit Verification)

- **Pytest Full Suite** (`.\.venv\Scripts\pytest.exe -v --tb=short` with `traceguard-kafka` running): **`82 passed, 0 failed, 0 skipped`** in `14m48s`, including all `13` tests in `tests/test_phase6_streaming.py` (`test_optional_live_kafka_kraft_end_to_end` ran live against `traceguard-kafka-kafka-1`). Note that `test_optional_live_kafka_kraft_end_to_end` skips automatically via `@pytest.mark.skipif(not is_broker_reachable(...))` when the optional Kafka broker is stopped.
- **Ruff** (`.\.venv\Scripts\ruff.exe check src tests`): **`All checks passed!`**.

---

## 12. Remaining Limitations

1. Single-node KRaft (`replication_factor=1`) provides local validation only and does not verify multi-broker replication failover or ISR quorum loss recovery.
2. Per-key ordering holds strictly within single partitions; cross-partition global chronological ordering is not guaranteed.
3. Synchronous per-message `Producer.flush()` in `OutboxDispatcher` trades raw peak burst throughput (`13.71 events/sec`) for per-message delivery confirmation; high-volume batching (`flush()` per chunk) is deferred unless throughput requirements grow.
4. Post-commit fail-open emission in ML, Lineage, and Recovery prevents streaming faults from impacting critical domain/recovery persistence at the cost of a small crash window between domain commit and outbox enqueue.
5. Distributed stream processing and lakehouse integration (Apache Spark / Iceberg) remain deferred to Phase 7.
