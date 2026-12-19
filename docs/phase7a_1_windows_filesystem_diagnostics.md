# TraceGuard Phase 7A.1 — Windows Hadoop Local Filesystem Compatibility Diagnostics

## 1. Root Cause Analysis

When Apache Spark `4.1.4` and Apache Iceberg `1.12.0` (`HadoopCatalog`) execute on Windows without a native Hadoop `winutils.exe` distribution (`HADOOP_HOME` unset), three Windows-specific behaviors trigger failures:

1. **Primary Filesystem Failure (`HadoopCatalog` / `RawLocalFileSystem`)**:
   Hadoop's default `org.apache.hadoop.fs.RawLocalFileSystem` invokes native shell utility `winutils.exe` (`Shell.getWinUtilsPath()`) inside `setPermission` / `mkOneDirWithMode` during directory and metadata operations such as `CREATE NAMESPACE` (`HadoopCatalog.createNamespace(HadoopCatalog.java:295)`).
2. **Hostname Validation (`Invalid Spark URL`)**:
   When a Windows machine name contains underscores (for example `DEV_WORKSTATION`), Spark's RPC URI parser rejects the default driver host unless `spark.driver.host=127.0.0.1` and `spark.driver.bindAddress=127.0.0.1` are explicitly configured.
3. **PySpark Worker Executable (`python3` Windows Alias)**:
   During Python UDF/DataFrame serialization (`Stage 1`), Spark worker initialization defaults to `python3` unless `PYSPARK_PYTHON` / `PYSPARK_DRIVER_PYTHON` (`spark.pyspark.python` / `spark.pyspark.driver.python`) is pinned to `sys.executable` (`<repo-root>\.venv\Scripts\python.exe`), causing the Windows Microsoft Store Python stub to intercept worker startup (`Python worker failed to connect back`).

**Result**: Configuring all three (`BareLocalFileSystem`, `127.0.0.1` driver bind, and `.venv` Python worker path) completely resolves Windows native execution without installing `winutils.exe`, modifying system environment variables, or adding Docker containers.

---

## 2. Actual Runtime & Library Compatibility Findings

- **PySpark / Spark**: `4.1.4` (`Py4J 0.10.9.9`), **Java**: `21.0.13.1` (`Temurin-21.0.13.1+2-LTS`), **Python**: `3.12.10`
- **Actual Hadoop Runtime Loaded by Spark `4.1.4`**: `3.4.2` (`org.apache.hadoop.util.VersionInfo.getVersion()` verified at runtime; `hadoop-client-runtime-3.4.2.jar`)
- **Apache Iceberg Runtime**: `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0` (`48,309,426` bytes cached in `~/.ivy2.5.2/jars/`)
- **Pure-Java Filesystem Workaround**: `com.globalmentor:hadoop-bare-naked-local-fs:0.1.0`
  - **License**: Apache-2.0 (`GlobalMentor, Inc.`)
  - **Compiler Target**: Java `8` (`<maven.compiler.release>8</maven.compiler.release>`)
  - **Published POM Dependency**: Single `provided`-scope dependency on `org.apache.hadoop:hadoop-common:3.3.4` (no transitive JAR conflicts introduced into Hadoop `3.4.2`).
  - **Contained Classes**:
    - `com.globalmentor.apache.hadoop.fs.BareLocalFileSystem`
    - `com.globalmentor.apache.hadoop.fs.NakedLocalFileSystem`
    - `com.globalmentor.apache.hadoop.fs.NakedLocalFileSystem$NakedLocalFileStatus`
  - **Runtime Binary Compatibility**: Verified compatible with Spark `4.1.4`'s bundled Hadoop `3.4.2` across `FileSystem.mkdirs`, file streams, Spark Parquet reads/writes, Iceberg `HadoopCatalog` namespace/table creation, inserts, snapshot commits, and historical snapshot time travel.

---

## 3. Safe Download & Checksum Verification

Downloaded via Python `urllib.request` with `15s` bounded timeout and max 2 retries into gitignored `<repo-root>\.cache\spark-jars\` (excluded in `.gitignore`, not added to `pyproject.toml`):

| Artifact | Size | Archive Check | Checksums |
|---|---:|---|---|
| `hadoop-bare-naked-local-fs-0.1.0.jar` | `9,106` bytes | `zipfile.ZipFile.testzip() == None` (`15` entries) | SHA-1 matched published `.sha1` (`cd03dc0f6e2b8d8957d97d421e95d9ceaa16b06b`); `.sha256` URL returned HTTP `404`; computed SHA-256 `e0cc30fb0531eb0b59468dc0abf5b257533d2365b5e9f45e795edd707aa78c62` |
| `hadoop-bare-naked-local-fs-0.1.0.pom` | Inspected | Valid XML POM | Verified `Apache-2.0` license & `provided` `hadoop-common:3.3.4` |

---

## 4. Isolated Diagnostic Execution Results (`scripts/diagnose_windows_iceberg.py`)

Executed against isolated diagnostic workspace `<repo-root>\data\lakehouse\diagnostics\bare_local_fs_test\run_69397419` (`local[2]`, `driver.memory=2g`, `shuffle.partitions=4`):

| Step | Test Case | Status | Observed Result |
|---|---|---|---|
| **Pre-check** | Filesystem class loading & selection | **PASS** | Loaded `BareLocalFileSystem`; `FileSystem.get(file:///)` selected `com.globalmentor.apache.hadoop.fs.BareLocalFileSystem` (raw FS: `NakedLocalFileSystem`) |
| **F** | `SparkSession` initialization | **PASS** | Spark `4.1.4`, Java `21.0.13.1`, Hadoop `3.4.2`, `local[2]`, driver `127.0.0.1` |
| **A** | Create local directory (`fs.mkdirs`) | **PASS** | Created `...\run_69397419\local_fs` cleanly |
| **B** | Write small text file (`fs.create`) | **PASS** | Wrote `28` bytes (`hello.txt`) |
| **C** | Read text file (`spark.read.text`) | **PASS** | Returned `['traceguard_bare_local_fs_ok']` |
| **D** | Write Spark Parquet dataset | **PASS** | Wrote `2` Parquet part files cleanly (`raw_parquet`) |
| **E** | Read Spark Parquet dataset | **PASS** | Returned all `3` expected rows |
| **G / H** | Iceberg `HadoopCatalog` & namespace creation | **PASS** | Created namespace `diag_catalog.diag_ns` (`SHOW NAMESPACES` confirmed `['diag_ns']`) |
| **I** | Iceberg table creation | **PASS** | Created `diag_catalog.diag_ns.sample_orders` (`USING iceberg`) |
| **J** | Iceberg batch inserts (`5` + `2` rows) | **PASS** | Committed two `append` batches cleanly |
| **K** | Read current Iceberg table | **PASS** | Returned all `7` rows |
| **L** | Inspect Iceberg snapshots | **PASS** | Recorded `2` snapshots: `7140871928514949597` (`append`) and `2375551309973238320` (`append`) |
| **M** | Iceberg historical time travel (`VERSION AS OF`) | **PASS** | Querying snapshot `7140871928514949597` returned `5` historical rows vs `7` current rows |
| **N** | Inspect Iceberg files & metadata on disk | **PASS** | Verified `4` Parquet data files under `data/` and `16` metadata artifacts (`v1.metadata.json`, `v2.metadata.json`, `v3.metadata.json`, `version-hint.text`, Avro manifest/snapshot files) |

> **Non-Fatal Warning Note**: Spark still prints `WARN Shell: Did not find winutils.exe` once during Hadoop `Shell` class static initialization; actual filesystem operations route through `BareLocalFileSystem` and succeed with exit code `0`.

---

## 5. Comparison of Windows Spark Options & Recommendation

| Option | Pros | Cons / Risks | Verdict |
|---|---|---|---|
| **Option A: Pure-Java `BareLocalFileSystem` (Tested Above)** | Zero `winutils.exe`, zero system env modifications, zero extra Docker containers, full Iceberg `HadoopCatalog` + Parquet + snapshots + time travel verified in `.venv` | Requires loading cached JAR via `spark.driver.extraClassPath`, setting `spark.driver.host=127.0.0.1`, and pinning `spark.pyspark.python` to `.venv` | **Recommended & Verified** |
| **Option B: Manual Windows `winutils.exe` / `HADOOP_HOME`** | Suppresses startup warning | Requires matching Hadoop 3.4.2 third-party native Windows binary and modifying system `HADOOP_HOME` | Unnecessary now that Option A passes 100% |
| **Option C: WSL2 / Linux Native** | Native POSIX `LocalFileSystem` | Requires maintaining a duplicate WSL Python `.venv` outside the Windows project directory | Unnecessary unless Linux-only native libs are needed later |
| **Option D: Isolated Docker (`-p traceguard-spark`)** | OS-isolated container execution | Consumes extra WSL2 RAM on a 16 GB laptop running `css_ams` and `traceguard-kafka` | Deferred unless future Phase 7B+ requires cluster/streaming isolation |

---

## 6. Recommended Next Step

Proceed cleanly with **Phase 7A implementation (`src/traceguard/spark_engine/`)** using **Option A** inside `session.py`:
1. Pin `com.globalmentor:hadoop-bare-naked-local-fs:0.1.0` + `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0` loading from local cached JARs via `spark.driver.extraClassPath`.
2. Enforce `spark.hadoop.fs.file.impl=com.globalmentor.apache.hadoop.fs.BareLocalFileSystem`, `spark.driver.host=127.0.0.1`, `spark.driver.bindAddress=127.0.0.1`, `spark.pyspark.python=sys.executable`, and `spark.pyspark.driver.python=sys.executable`.
3. Build `src/traceguard/spark_engine/`, Iceberg Bronze/Silver/Gold pipelines, DuckDB reconciliation, snapshot/time-travel/schema evolution, scale generator, benchmarks, Phase 3 lineage integration, `traceguard spark` CLI, and Dashboard Section K.
