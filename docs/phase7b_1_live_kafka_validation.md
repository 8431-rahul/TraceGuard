# TraceGuard Phase 7B.1 — Live Kafka -> Spark Structured Streaming -> Iceberg Validation

## 1. Environment & Protected Docker Verification

Live validation was performed on Windows 11 inside the project-local `.venv` environment (`<repo-root>\.venv`) against Apache Kafka KRaft running in Docker Desktop and Apache Spark + Apache Iceberg running locally on JVM `local[2]`.

| Component | Verified Value |
|---|---|
| Python | `3.12.10` (`<repo-root>\.venv`) |
| Apache Spark / PySpark | `4.1.4` |
| Apache Iceberg | `1.12.0` (`org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`) |
| Spark Kafka Connector | `org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4` |
| Hadoop / Filesystem | `3.4.2` / `com.globalmentor.apache.hadoop.fs.BareLocalFileSystem` (`0.1.0`) |
| Checkpoint Manager | `org.apache.spark.sql.execution.streaming.checkpointing.FileSystemBasedCheckpointFileManager` |
| Live Kafka Broker | `traceguard-kafka-kafka-1` (`Up (healthy)`, `127.0.0.1:9092->9092/tcp`) |
| Operational Topics (6, DLQ excluded) | `traceguard.pipeline-events`, `traceguard.quality-events`, `traceguard.anomaly-events`, `traceguard.incident-events`, `traceguard.lineage-events`, `traceguard.recovery-events` |
| Excluded Topic | `traceguard.dlq` |

### Docker Resource Protection Check (`docker ps -a` & `docker volume ls`)

All pre-existing Docker containers and volumes remained completely untouched throughout validation:

- **CSS AMS running containers**: `css_ams_web` (`Up`, `0.0.0.0:8080->80/tcp`), `css_ams_db` (`Up (healthy)`, `0.0.0.0:5432->5432/tcp`)
- **CSS AMS stopped containers preserved**: `clever_poincare`, `nervous_shockley`, `sweet_bhabha`, `magical_colden`, `amazing_tesla`
- **TraceGuard Kafka container**: `traceguard-kafka-kafka-1` (`Up (healthy)`, `127.0.0.1:9092->9092/tcp`)
- **Persistent volumes preserved**: `css_ams_pg_data`, `css_ams_ais_uploads`, `traceguard_kafka_data`, plus the 4 existing anonymous volumes

---

## 2. Hardening Fixes Implemented in Phase 7B.1

### 2.1 Strict `failOnDataLoss` Default & Explicit Override Warning
- Updated `config/spark.yaml` (`fail_on_data_loss: true`) and `SparkStreamingSettings.fail_on_data_loss: bool = True` in `src/traceguard/config/models.py`.
- Updated `create_kafka_streaming_source` in `src/traceguard/spark_engine/kafka_source.py` to default `failOnDataLoss` to `true` and emit a `WARNING` log whenever an operator explicitly passes `fail_on_data_loss=False` (`failOnDataLoss=false`).
- Updated `traceguard spark streaming run` in `src/traceguard/spark_cli.py` with an explicit `--allow-data-loss` opt-in flag that prints a `[yellow]WARNING:[/yellow]` before relaxing `failOnDataLoss`.
- Verified live against `127.0.0.1:9092` via `test_fail_on_data_loss_default_override_warning_and_live_guard`: requesting nonexistent offset `{"traceguard.pipeline-events": {"0": 999999999}}` raises an exception instead of silently continuing.

### 2.2 Windows `local[2]` Concurrency & Iceberg Snapshot Visibility Fixes
1. **Arrow-Backed Materialization (`src/traceguard/spark_engine/session.py`, `src/traceguard/spark_engine/streaming_writer.py`)**:
   - Enabled `spark.sql.execution.arrow.pyspark.enabled = true` in `get_or_create_spark_session` and converted small micro-batch Pandas materializations (`merge_operational_events`, `merge_rejected_events`, `merge_window_metrics_df`) to use Arrow cleanly, avoiding Windows `PythonWorkerFactory` socket timeouts when `q_events` and `q_metrics` run concurrently on `local[2]`.
2. **Cloned `foreachBatch` Sub-Session Synchronization (`src/traceguard/spark_engine/streaming_writer.py`)**:
   - Executed `merge_window_metrics_df` in `metrics_df.sparkSession` so local temp views stay scoped to Spark Structured Streaming's cloned sub-session, followed by `self.spark.sql(f"REFRESH TABLE {self.metrics_table}")` and `REFRESH TABLE` calls after operational and rejected `MERGE INTO` commits.
3. **Iceberg `CachingCatalog` Freshness (`src/traceguard/spark_engine/session.py`)**:
   - Diagnosed a deterministic single-event lag in `run_live_integration_test` where Iceberg's default 30-second `CachingCatalog` served an older 2-snapshot (`112`-row) table cache right after `run3_watermark_flush` committed Snapshot 3 (`113` rows).
   - Configured `.config(f"spark.sql.catalog.{cat}.cache-enabled", "false")` on `SparkCatalog`, ensuring immediate visibility of committed snapshots from local `HadoopCatalog` (`version-hint.text`) without stale cache reads.

---

## 3. Dedicated-Checkpoint Live Integration Validation (`traceguard spark streaming test --events 100`)

Executed against the dedicated persistent workspace checkpoint `data/lakehouse/checkpoints/kafka_to_iceberg` (`events` and `metrics_1m` subdirectories, without resetting or deleting checkpoints).

### 3.1 Post-Edit Live CLI Execution Summary
| Metric / Stage | Observed Value |
|---|---|
| Batch 1 Valid Events Published (`-25m` to `-5m`) | `100` |
| Batch 1 Malformed Events Published (`invalid JSON` + `event_version=9.9` w/ email PII) | `2` |
| Batch 2 Fresh Resume Events Published (`+15m`) | `10` |
| Batch 2 Explicit Late-Arrival Events Published (`-30m`) | `2` |
| Batch 3 Watermark Flush Event Published (`+16m`) | `1` |
| Total Fresh Valid Events Generated (`Batch 1 + 2 + Late + 3`) | `113` |
| Missing Fresh Published Event IDs in Iceberg | `[]` (`0` missing — 100% accounted for) |
| Run 1 (`srun-2f41393290e6`, resume from persisted checkpoint + Batch 1) | `accepted=1458` (consumed backlog published during prior pytest runs + 100 fresh valid), `rejected=28`, `duplicate=2`, `late=1287`, `micro_batches=8`, `metrics_rows_written=171` |
| Run 2 Restart Recovery (`srun-ede28c7f6433`, same checkpoint) | `accepted=12`, `rejected=0`, `duplicate=0`, `late=1`, `micro_batches=1` |
| Run 3 Watermark Flush (`srun-9fa903c2ee9e`, same checkpoint) | `accepted=1`, `rejected=0`, `duplicate=0`, `late=0`, `micro_batches=1` |
| Run 4 Empty Restart (`srun-90f4b4b36d8c`, same checkpoint) | `accepted=0`, `rejected=0`, `duplicate=0`, `late=0`, `micro_batches=0` |
| Cumulative Iceberg `traceguard.streaming.operational_events` | `1796` total rows, `1796` unique `event_id`s (`zero_duplicates_verified=True`), `10` latest snapshots tracked |
| Cumulative Iceberg `traceguard.streaming.rejected_events` | `34` total rows, `10` snapshots |
| Cumulative Iceberg `traceguard.streaming.pipeline_metrics_1m` | `271` rows, `7` snapshots |
| Workspace Checkpoint Status (`traceguard spark streaming status`) | `Events Checkpoint: exists=True \| last_offset=5 \| last_commit=5`; `Metrics 1m Checkpoint: exists=True \| last_offset=9 \| last_commit=9` |

*(Note: Isolated fresh-checkpoint live test `test_optional_live_kafka_spark_streaming_end_to_end` in pytest also independently verified exact per-batch counts `run1=100 accepted / 2 rejected`, `run2=12 accepted`, `run3=1 accepted`, `run4=0 accepted`, `missing_published_event_ids=[]`.)*

### 3.2 Snapshot History Observed (`traceguard spark streaming snapshots`)
- `traceguard.streaming.operational_events` latest snapshots:
  - `4720952919502347584` (`append`, `+1` record -> `1796` total)
  - `7674972913119217214` (`append`, `+12` records -> `1795` total)
  - `1683007702481131507` (`append`, `+112` records -> `1783` total)
- `traceguard.streaming.pipeline_metrics_1m` latest snapshots:
  - `5954538632758491294` (`append`, `+40` rows -> `271` total)
  - `6059559574971834631` (`append`, `+24` rows -> `231` total)
  - `1534503784459410563` (`append`, `+2` rows -> `207` total)

---

## 4. Event-Time Watermark & Micro-Batch Throughput Measurements

- **Event-Time Watermarking**: Verified both on the live workspace checkpoint (`1476` cumulative `is_late_event=true` rows flagged in `operational_events`; `pipeline_metrics_1m` materialized across `7` append snapshots) and in deterministic/live test `test_real_spark_structured_streaming_checkpoint_recovery_and_1m_watermark` (`PASSED`).
- **Observed Live Micro-Batch Durations & Throughput (`lakehouse_streaming_batches`)**:
  - `batch_id=12` (`197` input rows, `192` accepted, `4` rejected, `1` duplicate): `1.6675s` (**`118.14 rows/s`**)
  - `batch_id=10` (`198` input rows, `194` accepted, `4` rejected): `1.7437s` (**`113.55 rows/s`**)
  - `batch_id=11` (`198` input rows, `194` accepted, `4` rejected): `1.8887s` (**`104.83 rows/s`**)
  - `batch_id=6` (initial warm-up batch, `193` input rows): `9.8948s` (**`19.51 rows/s`**)
  - `batch_id=14` (restart batch, `12` input rows): `2.2221s` (**`5.4 rows/s`**)
  - `batch_id=15` (flush batch, `1` input row): `1.1431s` (**`0.87 rows/s`**)

---

## 5. Memory Footprint Under Live Streaming (`16 GB` Laptop Budget)

Measured separately per component across `run1`..`run4` in `srun-2f41393290e6`..`srun-90f4b4b36d8c`:

| Component | Run 1 | Run 2 (Restart) | Run 3 (Flush) | Run 4 (Empty Restart) |
|---|---|---|---|---|
| Python Driver Process RSS (`MB`) | `215.05` | `215.18` | `215.18` | `215.19` |
| Spark JVM Process RSS (`MB`) | `1376.61` | `1465.61` | `1499.8` | `1511.49` |
| Java Heap Used / Committed (`MB`) | `745.04 / 837.0` | `678.59 / 947.0` | `738.16 / 974.0` | `765.16 / 974.0` |
| Java Non-Heap Committed (`MB`) | `304.69` | `307.56` | `310.75` | `311.75` |
| Kafka KRaft Container (`MB`) | `440.1` | `440.3` | `440.4` | `440.3` |
| **Combined Footprint (`MB`)** | **`2031.76`** | **`2121.09`** | **`2155.38`** | **`2166.98`** |

---

## 6. Post-Final-Edit Verification Suite

All checks below ran cleanly after the final code changes (`session.py`, `streaming_writer.py`):

- **Pytest (`.\.venv\Scripts\pytest.exe -v`)**: **`105 passed, 0 failed, 0 skipped`** in `712.66s` (`0:11:52`) covering Phases 1 through 7B:
  - Phase 6 live Kafka KRaft integration (`test_optional_live_kafka_kraft_end_to_end`): `PASSED` (live broker at `127.0.0.1:9092`)
  - Phase 7B unit, offline, Arrow/Iceberg checkpoint recovery (`test_real_spark_structured_streaming_checkpoint_recovery_and_1m_watermark`), `failOnDataLoss` guard (`test_fail_on_data_loss_default_override_warning_and_live_guard`), and live Kafka -> Spark Structured Streaming -> Iceberg end-to-end (`test_optional_live_kafka_spark_streaming_end_to_end`): `10/10 PASSED`
  - Note: Offline/unit tests within `test_phase7b_kafka_spark_streaming.py` and earlier phase test files exercise synthetic fixtures or mocked broker objects where explicitly designed (e.g., `mock_online` in `test_cli_spark_streaming_offline_commands_and_dashboard_section_l`); the live integration tests run end-to-end against `127.0.0.1:9092`.
- **Ruff (`.\.venv\Scripts\ruff.exe check src tests scripts`)**: `All checks passed!` (`exit 0`).
- **CLI Validation (`traceguard spark streaming validate`)**: `PASSED | Spark=4.1.4 | Hadoop=3.4.2 | Broker Online=True (127.0.0.1:9092)`.
- **Streamlit Dashboard (`AppTest` on `src/traceguard/dashboard/app.py`)**: `len(at.exception) == 0`, Section `L. Real-Time Lakehouse Operations` rendered with live `ONLINE` broker metric, and `SparkSession.getActiveSession() is None`.

---

## 7. Remaining Limitations

1. **Single-Machine Execution Mode**: PySpark executes in `local[2]` single-JVM mode (not a multi-node YARN/Kubernetes cluster); Spark's adaptive query execution (`AQE`) is automatically disabled by Spark for stateful streaming queries (`MicroBatchExecution`).
2. **State Store Checksum Warnings on Windows**: `BareLocalFileSystem` (`0.1.0`) combined with `FileSystemBasedCheckpointFileManager` produces benign `ChecksumCheckpointFileManager: No checksum file found` warnings when reloading local state snapshot files without HDFS CRC sidecars.
3. **Combined Local Memory Budget**: Concurrent Spark (`~1.51 GB` JVM RSS) + Python (`~215 MB`) + Kafka KRaft (`~440 MB`) consumes `~2.17 GB`, so local Ollama (`qwen3:4b`) investigations should not be run simultaneously with heavy Spark streaming batches on a 16 GB laptop.
4. **Catalog Cache Setting**: `spark.sql.catalog.<catalog>.cache-enabled` is set to `false` for immediate `HadoopCatalog` snapshot visibility, trading microsecond metadata caching for zero stale-read consistency across sequential micro-batches and queries.
