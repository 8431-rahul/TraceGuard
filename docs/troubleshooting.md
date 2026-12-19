# TraceGuard — Troubleshooting Guide

| Symptom | Root Cause | Resolution |
|---|---|---|
| `HADOOP_HOME and hadoop.home.dir are unset` / `NativeIO$Windows.access0` in Spark | Standard Hadoop `RawLocalFileSystem` looks for `winutils.exe` on Windows | Verified `spark.hadoop.fs.file.impl = com.globalmentor.apache.hadoop.fs.BareLocalFileSystem` (`hadoop-bare-naked-local-fs-0.1.0.jar`) is loaded via `session.py`. |
| `ChecksumCheckpointFileManager: No checksum file found ... .snapshot` | Benign Spark warning when reloading local state files via `FileSystemBasedCheckpointFileManager` without HDFS CRC sidecars | Safe to ignore on local Windows disks; confirmed offset/commit logs stay consistent. |
| Iceberg table query misses row just written by streaming `MERGE INTO` | Default Iceberg `CachingCatalog` caches table snapshots for `30s` | Fixed in `session.py` (`spark.sql.catalog.<cat>.cache-enabled = false`) and `REFRESH TABLE` calls after streaming merges. |
| `Kafka broker is OFFLINE` during batch or recovery runs | Optional `traceguard-kafka` container stopped | Expected fail-open behavior: events persist in SQLite `streaming_outbox` (`PENDING`). Run `.\scripts\start_traceguard_streaming.ps1` and `traceguard streaming dispatch` when ready. |
| Streaming query fails with `failOnDataLoss` offset error | Kafka retention/topic offset gap for requested `startingOffsets` | Intentional safeguard (`failOnDataLoss=true`). Inspect topics/checkpoints before using explicit `--allow-data-loss` opt-in. |
| Ollama returns `UNAVAILABLE` or slow (`>400s`) Qwen3 CPU generation | Ollama server stopped, or Spark JVM (`~1.5 GB`) still loaded alongside Qwen3 | Run `ollama serve`; stop Spark (`stop_active_spark_session`) before invoking AI investigation (`traceguard health` shows `ActiveJVM=False`). |
| Recovery plan blocked as `STALE`, `EXPIRED`, or `MANUAL_INTERVENTION_REQUIRED` | Input fingerprint changed, TTL elapsed, or physical restore artifact missing | Generate a fresh plan (`traceguard recovery plan ...`), verify preconditions via `dry-run`, or restore missing CSV/Parquet files manually. |
| Dashboard shows `INSUFFICIENT_LIVE_BASELINE` in ML section | Fewer than `30` local execution observations recorded | Intentional guardrail (never falls back to simulated baselines). Execute pipelines until >= `30` live observations accumulate. |
