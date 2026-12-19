# Phase 7B — Kafka to Spark Structured Streaming to Apache Iceberg Architecture

## 1. Overview & Architecture

Phase 7B connects TraceGuard's Phase 6 Apache Kafka KRaft event broker (`127.0.0.1:9092`) directly to the Phase 7A Apache Spark `4.1.4` and Apache Iceberg `1.12.0` lakehouse (`HadoopCatalog: traceguard`).

```text
TraceGuard Outbox / Event Generator (Phase 6)
        |
        v
6 Operational Kafka KRaft Topics (127.0.0.1:9092)
[DLQ excluded from operational subscription]
        |
        v  (spark.readStream.format("kafka"), maxOffsetsPerTrigger=200,
            groupIdPrefix=traceguard-spark-iceberg)
   +----+------------------------------------------------+
   |                                                     |
   v                                                     v
Query 1: Events Ingestion (`events/` checkpoint)    Query 2: 1m Metrics (`metrics_1m/` checkpoint)
- UTF-8 + JSON parse & TraceGuardEvent v1.0 checks  - `withWatermark("event_timestamp", "10 minutes")`
- PII & raw-row redaction / rejection taxonomy      - `window("event_timestamp", "1 minute")`
- Intra-batch + cross-batch dedup on `event_id`     - `outputMode("append")` finalized windows
- Iceberg `MERGE INTO operational_events`           - Iceberg `MERGE INTO pipeline_metrics_1m`
- Iceberg `MERGE INTO rejected_events`              - Synced to SQLite `lakehouse_streaming_metrics_1m`
        |                                                |
        +--------------------+---------------------------+
                             v
      SQLite Operational Telemetry + Phase 3 Lineage
                             |
                             v
       Streamlit Section L — Real-Time Lakehouse Operations
```

### Batch vs Streaming Separation
- **Phase 7A Batch**: Processes bounded raw CSV datasets into `bronze.*`, `silver.*`, and `gold.daily_revenue` snapshots on demand (`traceguard spark run-batch`).
- **Phase 7B Streaming**: Continuously processes unbounded Kafka event streams in bounded micro-batches (`processingTime = 10s`, `maxOffsetsPerTrigger = 200`), maintaining separate query checkpoints and dedicated streaming Iceberg tables (`traceguard.streaming.operational_events`, `rejected_events`, `pipeline_metrics_1m`) while preserving reserved `traceguard.streaming.pipeline_events`.

---

## 2. Spark Kafka Connector & Verified Dependencies

- **Primary Connector Coordinate**: `org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4`
- **Pinned Offline Cache** (`<repo-root>\.cache\spark-jars\`):
  - `spark-sql-kafka-0-10_2.13-4.1.4.jar` (SHA-1 verified against Maven Central)
  - `spark-token-provider-kafka-0-10_2.13-4.1.4.jar`
  - `kafka-clients-3.9.1.jar` (exact version match for TraceGuard's Kafka `3.9.1` broker)
  - `commons-pool2-2.12.1.jar`
- **Bundled Dependencies Reused from PySpark `4.1.4`**: `lz4-java-1.8.0.jar`, `snappy-java-1.1.10.8.jar`, `zstd-jni-1.5.7-6.jar`, `slf4j-api`, `jsr305-3.0.0.jar`, `scala-parallel-collections_2.13-1.2.0.jar`, `spark-tags_2.13-4.1.4.jar`.
- Loaded explicitly via `spark.driver.extraClassPath` in `spark_engine/session.py`, avoiding unbounded Maven resolution on Windows.

---

## 3. Kafka Source, Offsets & Delivery Semantics

- **Subscribed Topics**: `traceguard.pipeline-events`, `traceguard.quality-events`, `traceguard.anomaly-events`, `traceguard.incident-events`, `traceguard.lineage-events`, `traceguard.recovery-events` (`traceguard.dlq` is explicitly rejected from operational subscription).
- **Consumer Group**: `traceguard-spark-iceberg` (independent of Phase 6 Python consumer group `traceguard-observability`).
- **Starting Offsets**: Defaults to `latest`; supports explicit `earliest` historical backfill on fresh runs. Once a query initializes its persistent checkpoint under `data/lakehouse/checkpoints/kafka_to_iceberg/`, Kafka offsets stored in the Spark checkpoint take precedence over `startingOffsets` on restart.
- **Trigger & Backpressure**: `processingTime=10 seconds`, `maxOffsetsPerTrigger=200`, explicit `failOnDataLoss=false` (configurable in `config/spark.yaml`).
- **Delivery Semantics (At-Least-Once + Idempotent Iceberg `MERGE INTO`)**:
  - Kafka + Spark Structured Streaming checkpointing provide at-least-once delivery across driver restarts.
  - Inside `foreachBatch`, accepted events are deduplicated intra-batch on `event_id` and committed atomically per table via Iceberg `MERGE INTO ... ON t.event_id = s.event_id WHEN NOT MATCHED THEN INSERT *`. Rejected events merge idempotently on `(kafka_topic, kafka_partition, kafka_offset)`.
  - Each individual Iceberg table `MERGE INTO` commits atomically as one snapshot; cross-table writes (`operational_events`, `rejected_events`, SQLite telemetry) commit sequentially inside `foreachBatch` and rely on idempotent replay on checkpoint recovery. Therefore, TraceGuard documents this honestly as **at-least-once with idempotent single-table Iceberg deduplication**, rather than claiming cross-system distributed two-phase commit.

---

## 4. Event-Time Processing, Late Arrivals & Quarantine

- **Event-Time Watermarking**: Query 2 applies `withWatermark("event_timestamp", "10 minutes")` over 1-minute tumbling windows grouped by `(pipeline_name, event_type)` using `outputMode("append")` and writes finalized windows into `traceguard.streaming.pipeline_metrics_1m`.
- **Late-Arrival Preservation**: Query 1 evaluates `event_timestamp` against the sliding watermark threshold and preserves late events inside `traceguard.streaming.operational_events` with `is_late_event = true` rather than silently discarding them.
- **Quarantine Taxonomy (`traceguard.streaming.rejected_events`)**:
  - Supported failure codes: `MALFORMED_JSON`, `MISSING_REQUIRED_FIELD`, `UNSUPPORTED_EVENT_VERSION`, `INVALID_TIMESTAMP`, `INVALID_EVENT_TYPE`, `PAYLOAD_VALIDATION_FAILED`.
  - Raw message excerpts pass through email/phone/API-key regex redaction (`redact_sensitive_excerpt`), preserving Kafka coordinates (`kafka_topic`, `kafka_partition`, `kafka_offset`) for manual operator inspection (`traceguard spark streaming rejected`). Rejected records are never auto-republished.

---

## 5. Lineage, Memory Monitoring & CLI / Dashboard Operations

- **Phase 3 Lineage Separation**: Registers Kafka topics (`kafka.<topic>`, `EXTERNAL`) -> Spark streaming queries -> Iceberg streaming tables (`iceberg://traceguard/streaming/...`) with snapshot IDs in `content_fingerprint` and Kafka offset ranges recorded separately in run/version metadata—never equating Kafka offsets with Iceberg snapshots or checkpoints with dataset versions.
- **Separate Memory Telemetry**: Reports Java JVM RSS (`ManagementFactory` + JVM process working set), Python driver RSS (`GetProcessMemoryInfo`), and live Kafka container memory (`docker stats --no-stream traceguard-kafka-kafka-1` when online) independently.

### Windows PowerShell CLI Reference
```powershell
traceguard spark streaming status
traceguard spark streaming validate
traceguard spark streaming tables
traceguard spark streaming run --starting-offsets latest --max-offsets-per-trigger 200 --duration-seconds 30
traceguard spark streaming metrics
traceguard spark streaming rejected
traceguard spark streaming snapshots --table streaming.operational_events
traceguard spark streaming test --events 100
```

---

## 6. Validation Summary & Known Limitations

### Observed Environment & Verification Results
- **Connector & Catalog Check (`traceguard spark streaming validate`)**: Verified `Spark=4.1.4`, `Hadoop=3.4.2`, `BareLocalFileSystem`, `KafkaSourceProvider`, `KafkaConsumer` (`3.9.1`), and `GenericObjectPool` (`commons-pool2 2.12.1`), plus Iceberg tables `traceguard.streaming.operational_events`, `traceguard.streaming.rejected_events`, and `traceguard.streaming.pipeline_metrics_1m` (with `traceguard.streaming.pipeline_events` preserved intact).
- **Windows Checkpoint Discovery**: Spark Structured Streaming's default `FileContextBasedCheckpointFileManager` fails on Windows without `winutils.exe` (`RawLocalFileSystem.setPermission`). TraceGuard configures `spark.sql.streaming.checkpointFileManagerClass = org.apache.spark.sql.execution.streaming.checkpointing.FileSystemBasedCheckpointFileManager`, routing checkpoint atomic metadata/commit/state writes through `BareLocalFileSystem` cleanly.
- **Automated Test Suite (`tests/test_phase7b_kafka_spark_streaming.py`)**: `8 passed, 1 skipped` covering DLQ exclusion, envelope schema parsing, all 6 rejection codes + PII redaction, intra-batch & cross-batch `MERGE INTO` Iceberg idempotency, Spark Structured Streaming checkpoint restart recovery across 4 restarts with 10-minute event-time watermark eviction (`pipeline_metrics_1m`), Phase 3 Kafka->Iceberg lineage, memory telemetry (`java_rss_mb` + `python_rss_mb`), CLI commands, and Dashboard Section L rendering (both `OFFLINE` and mocked `ONLINE` broker states without auto-starting Spark).
- **Live Kafka KRaft Execution Notice**: When `traceguard streaming broker start` was invoked in this session, Docker Desktop's engine daemon (`//./pipe/dockerDesktopLinuxEngine`) was not running on the host (`Broker Connection State: OFFLINE`). Live broker startup and `test_optional_live_kafka_spark_streaming_end_to_end` were therefore safely skipped without starting or reconfiguring Docker Desktop. Once Docker Desktop is running, execute:
  ```powershell
  traceguard streaming broker start
  traceguard spark streaming test --events 100
  ```

### Known Limitations
1. Single-machine `local[2]` execution shares driver JVM and Python memory within 16 GB laptop bounds (`driver_memory=2g`, `maxOffsetsPerTrigger=200`); it is not a distributed YARN/Kubernetes Spark cluster.
2. Delivery semantics are **at-least-once with idempotent per-table Iceberg `MERGE INTO` deduplication**, not cross-system two-phase commits across Iceberg and SQLite.
3. Because `traceguard.streaming.rejected_events` keys on `(kafka_topic, kafka_partition, kafka_offset)`, rejected records preserve redacted excerpts (`<= 320` chars) for manual inspection (`traceguard spark streaming rejected`) and are never automatically re-published.
