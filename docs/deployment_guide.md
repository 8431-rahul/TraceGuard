# TraceGuard — Deployment & Local Setup Guide

TraceGuard is designed for **zero-cloud local deployment** on Windows (`16 GB` RAM) inside an isolated Python `3.12` virtual environment.

---

## 1. Hardware & Software Prerequisites

| Prerequisite | Requirement | Notes |
|---|---|---|
| OS | Windows 10/11 (`WSL2` for Docker Desktop) | PowerShell 5.1+ scripts provided under `scripts/` |
| RAM | `16 GB` recommended | Avoid running heavy Spark JVM (`~1.5 GB`) simultaneously with Ollama `qwen3:4b` |
| Python | `3.12.10` (`>=3.12,<3.13`) | Isolated in `<repo-root>\.venv` |
| Java | Temurin JDK `17+` (verified on JDK `21.0.13.1`) | `JAVA_HOME` configured; required for PySpark/Iceberg |
| Spark/Iceberg/Kafka JARs | Cached locally offline | `BareLocalFileSystem 0.1.0` + `4` Kafka connector JARs in `.cache/spark-jars/`; `iceberg-spark-runtime-4.1_2.13:1.12.0` in `~/.ivy2.5.2/jars/` (or `~/.ivy2/jars/`) |
| Docker Desktop (Optional) | Required only for live Kafka | Uses isolated Compose project `-p traceguard-kafka` |
| Ollama (Optional) | Local inference on `127.0.0.1:11434` | `ollama pull qwen3:4b` and `ollama pull nomic-embed-text` |

---

## 2. Environment Configuration Precedence (`.env.example` vs `config/*.yaml`)

TraceGuard loads all pipeline, ML, AI, streaming, and Spark/Iceberg configuration from YAML files under `config/` (such as [../config/spark.yaml](../config/spark.yaml)) and the CLI `--project-root` argument. It does **not** automatically parse `.env` files.

- The only host environment variable read directly at runtime is `JAVA_HOME` (required for PySpark `4.1.4` and Apache Iceberg `1.12.0`, JDK `17+` / `21`).
- `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` are pinned programmatically to `sys.executable` inside `SparkSession` initialization so Spark never falls back to system Python stubs.
- See [../.env.example](../.env.example) for a minimal reference template.

---

## 3. Fresh-Clone Offline Spark, Iceberg & Kafka JAR Setup

Because `.cache/` and user home directories are excluded from Git, a fresh clone needs the `6` pinned Maven Central JARs downloaded locally once so Spark/Iceberg never invoke unpredictable runtime Maven resolution:

| Component | Exact Coordinate / Filename | Destination Path | Size (Bytes) | Verified SHA-256 |
|---|---|---|---|---|
| Apache Iceberg Spark Runtime | `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0` (`org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar`) | `~/.ivy2.5.2/jars/` (or `~/.ivy2/jars/`) | `48,309,426` | `3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82` |
| Windows Local Filesystem | `com.globalmentor:hadoop-bare-naked-local-fs:0.1.0` (`hadoop-bare-naked-local-fs-0.1.0.jar`) | `.cache/spark-jars/` | `9,106` | `e0cc30fb0531eb0b59468dc0abf5b257533d2365b5e9f45e795edd707aa78c62` |
| Spark SQL Kafka Connector | `org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4` (`spark-sql-kafka-0-10_2.13-4.1.4.jar`) | `.cache/spark-jars/` | `491,860` | `94f9514f64b319aa31c3b2061bf2fb75700f82e14845fda71337a13696855710` |
| Spark Kafka Token Provider | `org.apache.spark:spark-token-provider-kafka-0-10_2.13:4.1.4` (`spark-token-provider-kafka-0-10_2.13-4.1.4.jar`) | `.cache/spark-jars/` | `66,671` | `b641257bf720279865206a9cd8d69691c8004bc18e653829c6e1aa1d748c6716` |
| Apache Kafka Clients | `org.apache.kafka:kafka-clients:3.9.1` (`kafka-clients-3.9.1.jar`) | `.cache/spark-jars/` | `9,215,194` | `7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9` |
| Apache Commons Pool2 | `org.apache.commons:commons-pool2:2.12.1` (`commons-pool2-2.12.1.jar`) | `.cache/spark-jars/` | `152,289` | `5273c8bc8c0dca2211175c0d27efbd7228efae99689aac001a8e1ef8e872e9ef` |

> **Checksum note:** Maven Central publishes `.sha1` (`cd03dc0f6e2b8d8957d97d421e95d9ceaa16b06b`) for `hadoop-bare-naked-local-fs-0.1.0.jar`, while its upstream `.sha256` endpoint returns HTTP `404` (see [phase7a_1_windows_filesystem_diagnostics.md](phase7a_1_windows_filesystem_diagnostics.md)). Use the verified SHA-256 values above after downloading.

**Download & Verify via Python (`urllib` with bounded timeout, from repository root):**

```powershell
.\.venv\Scripts\python.exe -c @"
import hashlib, pathlib, urllib.request

artifacts = [
    ("https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar",
     pathlib.Path.home() / ".ivy2.5.2/jars/org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar",
     "3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82"),
    ("https://repo1.maven.org/maven2/com/globalmentor/hadoop-bare-naked-local-fs/0.1.0/hadoop-bare-naked-local-fs-0.1.0.jar",
     pathlib.Path(".cache/spark-jars/hadoop-bare-naked-local-fs-0.1.0.jar"),
     "e0cc30fb0531eb0b59468dc0abf5b257533d2365b5e9f45e795edd707aa78c62"),
    ("https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.1.4/spark-sql-kafka-0-10_2.13-4.1.4.jar",
     pathlib.Path(".cache/spark-jars/spark-sql-kafka-0-10_2.13-4.1.4.jar"),
     "94f9514f64b319aa31c3b2061bf2fb75700f82e14845fda71337a13696855710"),
    ("https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.1.4/spark-token-provider-kafka-0-10_2.13-4.1.4.jar",
     pathlib.Path(".cache/spark-jars/spark-token-provider-kafka-0-10_2.13-4.1.4.jar"),
     "b641257bf720279865206a9cd8d69691c8004bc18e653829c6e1aa1d748c6716"),
    ("https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar",
     pathlib.Path(".cache/spark-jars/kafka-clients-3.9.1.jar"),
     "7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9"),
    ("https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.1/commons-pool2-2.12.1.jar",
     pathlib.Path(".cache/spark-jars/commons-pool2-2.12.1.jar"),
     "5273c8bc8c0dca2211175c0d27efbd7228efae99689aac001a8e1ef8e872e9ef"),
]

for url, dest, expected_sha in artifacts:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if not dest.exists():
        with urllib.request.urlopen(url, timeout=30) as resp:
            dest.write_bytes(resp.read())
    actual_sha = hashlib.sha256(dest.read_bytes()).hexdigest()
    assert actual_sha == expected_sha, f"Checksum mismatch for {dest}: {actual_sha}"
    print(f"OK {dest} ({dest.stat().st_size} bytes)")
"@
```

Verify Spark runtime readiness without launching a JVM:

```powershell
.\.venv\Scripts\traceguard.exe spark status
.\.venv\Scripts\traceguard.exe spark streaming status
```

---

## 4. Reproducible Setup Procedure (PowerShell)

1. **Create virtual environment & install pinned package dependencies** (if setting up fresh):
   ```powershell
   py -3.12 -m venv .venv
   .\.venv\Scripts\pip install -e ".[dev]"
   ```
2. **Initialize directories, run SQLite migrations, & validate environment**:
   ```powershell
   .\scripts\setup_traceguard.ps1
   ```
   *(Never modifies system Python/Anaconda, never downloads models/JARs automatically, and never touches other Docker projects.)*
3. **Check 14-subsystem live readiness**:
   ```powershell
   .\scripts\run_health_checks.ps1
   ```
4. **Start & stop TraceGuard's optional Kafka KRaft broker safely**:
   ```powershell
   # Start ONLY traceguard-kafka and create topics
   .\scripts\start_traceguard_streaming.ps1

   # Stop ONLY traceguard-kafka (preserves traceguard_kafka_data volume and CSS AMS)
   .\scripts\stop_traceguard_streaming.ps1
   ```

---

## 5. Recommended Workload Order on 16 GB RAM

1. **Batch & Analytics**: `traceguard init-demo-data`, `traceguard run-all`, `traceguard ml detect --source simulated` (`~200–300 MB` Python RSS).
2. **Spark / Kafka Streaming** (stop Ollama generation first): run `start_traceguard_streaming.ps1`, then `traceguard spark run-batch` or `traceguard spark streaming run --available-now` (`~2.0–2.2 GB` combined Python + JVM + Kafka).
3. **AI Root-Cause Investigation** (ensure Spark JVM is stopped cleanly via `ActiveJVM=False`): `traceguard ai investigate --incident <incident-id>`.
4. **Interactive Control Center**: `traceguard dashboard` (opens Streamlit cleanly without launching Spark, Kafka, or Ollama on startup).
