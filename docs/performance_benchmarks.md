# TraceGuard — Performance Benchmarks Summary

Detailed multi-trial benchmark methodology, raw measurements, and analysis are recorded in [phase8_performance_benchmarks.md](phase8_performance_benchmarks.md) and `data/lakehouse/benchmarks/phase8_benchmarks.json`.

## Verified Highlights (`16 GB` Windows 11 Laptop, Synthetic Data)
- **DuckDB `2.0.1` Batch (`250,000` orders)**: Cold `0.1442 s` | Warm Median `0.1134 s` (`p95 = 0.1162 s`) | **`2,202,643.17 rows/s`**
- **Apache Spark `4.1.4` `local[2]` Batch (`250,000` orders)**: JVM init `9.0498 s` + Cold `13.5015 s` | Warm Median `2.7115 s` (`p95 = 3.1485 s`) | **`88,545.73 rows/s`** (`1180.93 MB` Java RSS, `220.86 MB` Python RSS)
- **Kafka Live Publishing (`100` events x `3` trials)**: Median `1.1157 s` (`89.63 events/s`)
- **Kafka Consumer Processing (`100` events x `3` trials)**: Median `12.3872 s` (`8.07 events/s`, bounded by per-message SQLite ACID writes)
- **Spark Structured Streaming + Iceberg**: Peak `118.14 input rows/s` (`1.6675 s` for `197` rows in `batch_id=12`), `1796` unique operational rows across `10` snapshots, `271` 1m metric rows across `7` snapshots, `~2.17 GB` peak combined Spark + Python + Kafka RSS
- **Hybrid RAG Retrieval**: Median `9.42 ms` (`p95 = 10.82 ms`) across FTS5 + NumPy dense embeddings + RRF
- **Local LLM (`qwen3:4b` CPU, sequential post-Spark)**: Short probe `14.45 s` (`12.58 tok/s`); full 2193-token RAG investigations recorded at `468.85 s` – `3680.95 s` depending on load
- **Deterministic Recovery (`REPLAY_FROM_RAW` on `300` orders x `3` trials)**: Median `4.776 s` (`62.81 orders/s`)
