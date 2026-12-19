# Phase 7A — Distributed Data Processing & Apache Iceberg Lakehouse Architecture

## 1. Overview & Design Goals

Phase 7A introduces **Apache Spark 4.1.4 (PySpark)** and **Apache Iceberg 1.12.0** to TraceGuard while preserving all Phase 1–6.1 pipelines, Parquet datasets, SQLite operational stores, ML anomaly models, RAG AI investigation tools, human-approved recovery, and Kafka KRaft streaming without modification.

### Key Architectural Principles
1. **Non-Destructive Coexistence**: Phase 1 DuckDB/Parquet files (`data/bronze/`, `data/silver/`, `data/gold/`) remain untouched. The Iceberg lakehouse operates under `data/lakehouse/warehouse/` (`catalog: traceguard`, `type: hadoop`).
2. **Pure-Java Windows Compatibility**: Uses pre-cached `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0` + `com.globalmentor:hadoop-bare-naked-local-fs:0.1.0` (`BareLocalFileSystem`) via `spark.driver.extraClassPath`, eliminating the need for `winutils.exe` or system-wide `HADOOP_HOME` changes. See [Phase 7A.1 Windows Diagnostics](phase7a_1_windows_filesystem_diagnostics.md).
3. **Single-Machine Resource Discipline**: Tuned for a 16 GB RAM Windows 11 laptop (`spark.master=local[2]`, `spark.driver.memory=2g`, `spark.sql.shuffle.partitions=4`, `spark.default.parallelism=2`, AQE enabled).
4. **Honest Distributed Limitation Disclosure**: Spark `local[2]` demonstrates Spark's Catalyst planner, DataFrame API, and Iceberg catalog transactions locally in one JVM process. It is **not** a multi-node distributed compute cluster.
5. **Lazy JVM Startup**: Opening CLI status commands or the Streamlit Operations Control Center **never** starts a `SparkSession` automatically; PySpark initializes only on explicit execution commands or interactive UI buttons and shuts down explicitly in `finally:` blocks.

---

## 2. Verified Compatibility Stack

| Component | Exact Verified Version / Coordinate | Notes |
| --- | --- | --- |
| Python | `3.12.10` (`.venv`) | Existing Phase 1–6.1 virtual environment |
| Java Runtime | Eclipse Temurin OpenJDK `21.0.13.1` (Java 21 LTS) | Configured via `JAVA_HOME` |
| Apache Spark / PySpark | `4.1.4` / `py4j==0.10.9.9` | `spark.master=local[2]`, `UTC` session timezone |
| Apache Iceberg Runtime | `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0` | Pre-cached at `~/.ivy2.5.2/jars/` (offline safe) |
| Scala Binary Compatibility | `2.13` | Matched to Spark `4.1.4` & Iceberg runtime |
| Hadoop Common (Spark Bundled) | `3.4.2` | Bundled with PySpark 4.1.4 |
| Windows Local Filesystem | `com.globalmentor:hadoop-bare-naked-local-fs:0.1.0` | `.cache/spark-jars/hadoop-bare-naked-local-fs-0.1.0.jar` |

### Mandatory Windows Spark Settings (`config/spark.yaml` & `spark_engine/session.py`)
- `spark.driver.host = 127.0.0.1` and `spark.driver.bindAddress = 127.0.0.1` (prevents URI hostname rejection when the Windows computer name contains `_`).
- `spark.pyspark.python = sys.executable` and `spark.pyspark.driver.python = sys.executable`.
- `spark.hadoop.fs.file.impl = com.globalmentor.apache.hadoop.fs.BareLocalFileSystem` verified live via Java reflection on startup (`selected_bare_local_fs=True`).
- `spark.sql.extensions = org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions`.

---

## 3. Lakehouse Catalog & Partitioning Layout

Catalog URI: `traceguard` (`HadoopCatalog` rooted at `data/lakehouse/warehouse/`, where the warehouse directory is resolved locally as a `file:///` URI from the project's configured storage location)

| Layer | Iceberg Table FQN | Partition Spec | Role & Rules |
| --- | --- | --- | --- |
| `bronze` | `traceguard.bronze.customers` | Unpartitioned (small dimension) | Raw CSV preservation + `ingestion_timestamp`, `source_file_path`, provenance columns |
| `bronze` | `traceguard.bronze.orders` | Unpartitioned (preserve raw arrival) | Raw CSV preservation + provenance metadata |
| `silver` | `traceguard.silver.customers` | Unpartitioned | Standardized types, trimmed strings, duplicate & invalid row removal -> Parquet quarantine |
| `silver` | `traceguard.silver.orders` | `PARTITIONED BY (months(order_timestamp))` | Validated orders filtered against valid `silver.customers` & `transaction_amount > 0` |
| `gold` | `traceguard.gold.daily_revenue` | `PARTITIONED BY (months(order_date))` | Daily `transaction_count`, `daily_revenue`, `average_order_value`, `total_customers` matching DuckDB SQL |
| `streaming` | `traceguard.streaming.pipeline_events` | `PARTITIONED BY (days(event_timestamp))` | Reserved schema-ready table for future Phase 7B Spark Structured Streaming integration |

### Partitioning Design Choice
Date-based `months(...)` hidden Iceberg partitioning prevents the small-file explosion caused by `days(order_date)` on modest daily data volumes and avoids high-cardinality shuffles (such as partitioning orders by `customer_id`).

---

## 4. Pipeline Parity, Reconciliation & SQLite Observability

1. **Spark Batch Pipelines (`SparkPipelineRunner`)**:
   - Reads raw CSVs -> appends provenance & writes `bronze.*` Iceberg tables -> applies quality validation (`transforms.py` + Phase 1 `DataQualityEngine`) routing bad records to `data/lakehouse/quarantine/*.parquet` -> writes `silver.*` and aggregates `gold.daily_revenue` using identical UTC daily revenue SQL/window logic to `compute_daily_revenue_mart_duckdb`.
2. **DuckDB vs Spark Reconciliation**:
   - `reconcile_with_duckdb()` compares row counts, date sets, transaction counts, distinct customer counts, total revenue, and max daily revenue / AOV divergence against configurable tolerances (`0.01`).
3. **SQLite Lakehouse Tables (`src/traceguard/metadata/database.py`)**:
   - `lakehouse_pipeline_runs`
   - `lakehouse_table_snapshots`
   - `lakehouse_schema_history`
   - `lakehouse_benchmarks`
4. **Phase 3 Lineage Integration (`SparkLineageRecorder`)**:
   - Registers Iceberg outputs using distinct dataset IDs (`iceberg.traceguard.<namespace>.<table>`), canonical URIs (`iceberg://traceguard/<namespace>/<table>`), `file_format="iceberg"`, and `content_fingerprint="iceberg_snapshot:<snapshot_id>"`, never overwriting existing Phase 1 Parquet lineage nodes.

---

## 5. Iceberg Snapshots, Time Travel & Safe Schema Evolution

- **Snapshot History**: `list_table_snapshots()` queries `{table}.snapshots` metadata tables and syncs snapshot IDs, parent IDs, operations, added/total record counts, and file metrics into SQLite.
- **Time Travel (`VERSION AS OF`)**: `query_snapshot_time_travel()` reads historical state via `SELECT * FROM {table} VERSION AS OF {snapshot_id}` and compares row/revenue totals against the current table snapshot.
- **Safe Schema Evolution**: `evolve_add_nullable_column()` allows only additive nullable columns (`STRING`, `INT`, `BIGINT`, `DOUBLE`, `BOOLEAN`, `DATE`, `TIMESTAMP`) via `ALTER TABLE ... ADD COLUMNS (...)` and audits every before/after schema and snapshot ID in `lakehouse_schema_history`. Unsafe/complex non-additive changes are explicitly rejected.
- **Maintenance Preview**: `inspect_table_maintenance_preview()` inspects `{table}.files`, `{table}.manifests`, and `{table}.history` non-destructively without running `expire_snapshots` by default.

---

## 6. CLI & Dashboard Reference

### `traceguard spark` Commands (Windows PowerShell)
```powershell
traceguard spark status
traceguard spark validate
traceguard spark generate-data --orders 250000 --seed 42
traceguard spark run-batch
traceguard spark tables
traceguard spark snapshots --table gold.daily_revenue
traceguard spark time-travel --table gold.daily_revenue --snapshot-id <id>
traceguard spark evolve-schema --table silver.orders --column data_quality_tag --type STRING
traceguard spark benchmark --orders 250000 --trials 3
traceguard spark benchmark-report
```

### Dashboard Section K (`K. Big Data & Lakehouse Operations`)
Located in `src/traceguard/dashboard/lakehouse_section.py`, displaying runtime status, Iceberg catalog inventory, Spark batch metrics, DuckDB reconciliation, interactive `VERSION AS OF` time travel, schema evolution history, scale benchmark visualizations, non-destructive maintenance previews, and Phase 3 Iceberg lineage links without auto-starting Spark on load.

---

## 7. Measured Local Scale Benchmark & Batch Validation Results

### Live Workspace Batch Execution (`traceguard spark run-batch`)
Executed against existing synthetic CSV inputs (`5,000` customers, `30,000` orders):

| Pipeline | Status | Bronze Rows | Silver/Gold Rows | Duration (s) | Iceberg Snapshot ID |
| --- | --- | ---: | ---: | ---: | --- |
| `spark_customers_ingestion` | `SUCCESS` | 5,000 | 5,000 | 40.252 | `4954805755467072612` |
| `spark_orders_ingestion` | `SUCCESS` | 30,000 | 30,000 | 19.367 | `2591992173582072387` |
| `spark_daily_revenue_mart` | `SUCCESS` | - | 30 | 5.625 | `5152410052027277389` |

- **DuckDB Reconciliation**: `PASSED` (`2,465,348.80` Spark total revenue vs `2,465,348.80` DuckDB total revenue; `max_daily_revenue_diff = 0.0`).
- **Schema Evolution (`traceguard.silver.orders`)**: Added nullable `data_quality_tag STRING` preserving all `30,000` rows and historical snapshot `2591992173582072387`.

### DuckDB vs Spark + Iceberg Benchmark (`250,000` Orders / `25,000` Customers)
Generated in bounded `50,000`-row chunks (`3.454s` elapsed) at `data/spark_benchmarks/orders_250000_seed_42/` (`0.72 MB` customers, `5.96 MB` orders), `warmup=1`, `trials=3`, `seed=42`:

| Metric | DuckDB (In-Process C++) | Spark 4.1.4 + Parquet (`local[2]`) |
| --- | ---: | ---: |
| Measured Trials (s) | `0.1991`, `0.2009`, `0.2130` | `4.4603`, `3.9712`, `3.0177` |
| Median Duration (s) | **0.2009** | 3.9712 |
| P95 Duration (s) | 0.2130 | 4.4603 |
| Mean Throughput (rows/sec) | **1,223,691** | 65,507 |
| Gold Output Rows | 60 | 60 |
| Gold Total Revenue | 20,551,464.37 | 20,551,464.37 |

- **Reconciliation**: `PASSED` (`max_revenue_diff = 0.0`).
- **Spark Session Init**: `12.945s`; Warmup Run: `19.103s`; Peak Python Driver Process RSS: `283.63 MB`.
- **Conclusion**: On a single 16 GB Windows laptop with sub-million-row local files, embedded C++ vectorized **DuckDB is faster** (`0.2009s` vs `3.9712s` median) because Spark pays JVM/Catalyst planning, shuffle boundary, and local disk serialization overhead without multi-node parallelism. Spark + Iceberg delivers ACID table snapshots, time travel, schema evolution, and scalable partitioned table semantics ready for larger or distributed environments.
