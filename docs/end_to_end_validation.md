# TraceGuard — End-to-End & Fault Resilience Validation

## 1. Cross-Phase End-to-End Suite (`tests/test_phase8_end_to_end.py`)

Both isolated workflows exercise the full data engineering lifecycle on deterministic synthetic datasets without mutating workspace databases or checkpoints:

1. **Offline CI E2E (`test_phase8_end_to_end_offline_spark_iceberg_ai_recovery`, `@pytest.mark.end_to_end`, `@pytest.mark.spark`)**:
   - Generates `80` synthetic customers & `400` orders -> runs Bronze/Silver/Gold batch pipelines -> archives clean baseline snapshot.
   - Injects `duplicate_burst` fault on `orders_ingestion` -> creates quality incident & lineage downstream impact.
   - Runs RAG incident investigation (`OfflineDeterministicOllamaClient`, explicitly labeled `ai_mode="MOCKED_OFFLINE_DETERMINISTIC"` to prevent Spark+Qwen3 memory contention on `16 GB` RAM).
   - Executes `REPLAY_FROM_RAW` recovery (`plan -> dry_run -> approve -> execute -> reconcile`), advancing `silver.orders` to a new `VALID` version with complete audit events (`PLAN_CREATED`, `DRY_RUN_EXECUTED`, `PLAN_APPROVED`, `EXECUTION_COMPLETED`).
   - Emits recovery completion event into SQLite `streaming_outbox` and processes it via Spark + Iceberg `process_raw_microbatch` into `traceguard.streaming.operational_events`.
2. **Live Broker E2E (`test_phase8_end_to_end_live_kafka_spark_streaming_and_recovery`, `@pytest.mark.kafka_live`)**:
   - Dispatches outbox events to the live Kafka KRaft broker (`127.0.0.1:9092`), executes `SparkStreamingService.run_live_integration_test(events=20)` end-to-end across checkpoint restarts & watermark flushing (`missing_published_event_ids == []`, `zero_duplicates_verified is True`), alongside full batch fault + recovery validation.

---

## 2. Failure & Resilience Matrix (`tests/test_phase8_failure_resilience.py`)

| Failure Scenario | Verified Outcome | State / Safeguard Preserved |
|---|---|---|
| Kafka broker unavailable (`127.0.0.1:19099`) | Batch pipelines succeed; outbox retains `PENDING` / `FAILED` rows | Zero silent event loss |
| Duplicate Kafka message & invalid JSON | First processed, duplicate skipped (`dup=True`), broken JSON -> DLQ | Idempotent SQLite dedup + DLQ row |
| Path traversal & Spark SQL injection | `PermissionError` outside approved dirs; `ValueError` on unsafe identifiers | Filesystem & SQL integrity |
| Upstream missing raw file (`customers.csv`) | `customers_ingestion` & `daily_revenue_mart` fail (`DEPENDENCY_BLOCKED`) | Prior `VALID` Silver Parquet preserved |
| SQLite error mid-transaction | Explicit `rollback()` restores pre-transaction row count cleanly | ACID metadata consistency |
| Ollama offline & malformed LLM JSON | Returns `UNAVAILABLE` / `VALIDATION_FAILED` explicitly | Deterministic Recovery stays usable (`DRAFT`) |
| Expired plan / tampered hash / missing restore version / failed promotion | Approval blocked (`expired` / `hash mismatch`); missing version -> `MANUAL_INTERVENTION_REQUIRED`; failed swap -> `ROLLED_BACK` | Byte-identical active Parquet preserved |
| Offline broker during Spark streaming & corrupt/missing checkpoints | Explicit `SparkEnvironmentError("OFFLINE")` and `_inspect_single_checkpoint` diagnostic | Fail-safe non-corruption |

### Scenarios Requiring Explicit Manual Intervention
- Restoring a `VALID` version whose physical snapshot artifact is missing from disk (`MANUAL_INTERVENTION_REQUIRED`).
- Recovering a missing upstream raw source CSV (`REPLAY_FROM_RAW` precondition fails until source CSV is restored).
- Kafka offset gaps under `failOnDataLoss=true` (requires operator inspection rather than silent data skipping).
