# TraceGuard — GitHub Actions Offline CI Failure Resolution

- **Date:** 2026-12-19
- **Baseline Commit:** `dd24272` (`96 passed, 4 failed, 17 deselected`)
- **Resolution Target:** Make all `100` offline CI tests (`pytest -m "not spark and not kafka_live and not ollama_live" -v`) pass on a clean Ubuntu GitHub Actions runner without downloading Spark/Iceberg/Kafka JARs, loosening runtime readiness checks, or skipping tests.

---

## 1. Root Cause of the Four Failures

1. **`tests/test_phase7a_spark_iceberg.py::test_spark_config_loaded_and_paths_resolved`**
   - **Root Cause:** After asserting Spark/Iceberg YAML configuration and `warehouse_uri`, the unit test called `paths.iceberg_jar.is_file()` and `paths.bare_local_fs_jar.is_file()`, assuming locally cached JAR files exist under `~/.ivy2.5.2/jars/` and `.cache/spark-jars/`. A clean GitHub Actions runner intentionally lacks these pre-cached local JARs.
2. **`tests/test_phase7a_spark_iceberg.py::test_java_and_runtime_diagnostics`**
   - **Root Cause:** The test called `check_java_runtime(min_version=17)` and `inspect_spark_runtime_status(cfg)` directly against the host runner environment and asserted `ready is True`, `iceberg_jar_exists is True`, and `bare_local_fs_jar_exists is True`, coupling a unit test to host Java installation and local Ivy/Spark JAR caches.
3. **`tests/test_phase7b_kafka_spark_streaming.py::test_topic_subscription_and_dlq_exclusion`**
   - **Root Cause:** While verifying `resolve_operational_topics()` and DLQ exclusion, the test also called `inspect_streaming_prerequisites(cfg)` without mocking runtime JAR availability and asserted `prereqs["streaming_jars_ready"] is True`, failing on clean runners lacking the four Kafka connector JARs.
4. **`tests/test_phase8_health_checks.py::test_cli_health_json_command`**
   - **Root Cause (Primary):** `src/traceguard/monitoring/health.py` (`_check_ollama_and_models`) accessed `st.error_message` when `st.available` was `False`, whereas `OllamaStatus` (`src/traceguard/ai/models.py`) defines `status_message: str` (not `error_message`). The existing unit test had masked this bug by mocking `OllamaClient.check_status` with `side_effect=RuntimeError("Offline")`, bypassing the `if not st.available:` branch.
   - **Root Cause (Secondary JSON Wrapping Bug Exposed by Regression Testing):** In `src/traceguard/cli.py` (`system_health`), `traceguard health --json` emitted JSON via `console.print(report.model_dump_json(indent=2))` using `Console(width=140)`, which inserted raw newline line-breaks inside long JSON string values and caused `json.loads()` to fail with `JSONDecodeError: Invalid control character`.

---

## 2. Production Code Changes

1. **`src/traceguard/monitoring/health.py` (`_check_ollama_and_models`, line 473)**:
   - Replaced `st.error_message` with `st.status_message`:
     ```python
     summary=st.status_message or f"Ollama offline at {o_cfg.base_url}."
     ```
   - Preserves exception handling (`except Exception`), `available=True` healthy/degraded model checks, `embedding_model` and `llm_model` offline/online status propagation, and Pydantic JSON serialization.
2. **`src/traceguard/cli.py` (`system_health`, line 276)**:
   - Replaced `console.print(report.model_dump_json(indent=2))` with `typer.echo(report.model_dump_json(indent=2))` so `--json` output is never line-wrapped by Rich `Console(width=140)`.

---

## 3. Test Changes

1. **`tests/test_phase7a_spark_iceberg.py`**:
   - **`test_spark_config_loaded_and_paths_resolved`**: Separated configuration/path-resolution assertions from disk JAR existence. Verifies `local[2]`, `2g` driver memory, `4` shuffle partitions, `traceguard` `hadoop` catalog, Iceberg `1.12.0`, `250_000` scale tier, `warehouse_dir` & `file:///` `warehouse_uri`, and expected resolved filenames for Iceberg JAR, `BareLocalFileSystem` JAR, and all four `KAFKA_CONNECTOR_JARS` without requiring JAR files to exist on disk.
   - **`test_java_and_runtime_diagnostics`**: Made deterministic with `monkeypatch` and temporary JAR files in `tmp_path`, testing `check_java_runtime` version parsing plus three `inspect_spark_runtime_status` scenarios:
     1. Complete prerequisites (`PySpark`, `Py4J`, `Java 21`, Iceberg JAR, `BareLocalFileSystem` JAR, all 4 Kafka JARs) -> `ready=True`, `streaming_jars_ready=True`, `missing_prerequisites=[]`.
     2. Missing Iceberg JAR -> `ready=False`, `streaming_jars_ready=False`, missing Iceberg JAR reported in `missing_prerequisites`.
     3. Missing Kafka connector JARs -> `ready=True`, `streaming_jars_ready=False`, missing JAR names accurately reported in `missing_prerequisites`.
2. **`tests/test_phase7b_kafka_spark_streaming.py`**:
   - **`test_topic_subscription_and_dlq_exclusion`**: Kept `resolve_operational_topics(cfg)` verification untouched (`6` operational topics selected, DLQ excluded, explicit DLQ override raises `ValueError`). Mocked `inspect_spark_runtime_status` and `TopicAdminService.get_broker_status` when checking `inspect_streaming_prerequisites(cfg)` for `consumer_group_id == "traceguard-spark-iceberg"` and `6` non-DLQ topics, and added a strict missing-JAR check confirming real `inspect_streaming_prerequisites(cfg)` returns `spark_ready=False` and `streaming_jars_ready=False` when JARs are absent.
3. **`tests/test_phase8_health_checks.py`**:
   - Updated `test_unified_health_checks_cover_all_14_components_and_disk_warning` to exercise `OllamaStatus(available=False, status_message=...)` (verifying `status_message` propagation, `embedding_model`/`llm_model` `OFFLINE` status, and `model_dump_json()` serialization) as well as `OllamaStatus(available=True, ...)` (`HEALTHY` statuses).
   - Updated `test_cli_health_json_command` to parse `json.loads(res.output)` and assert all `14` components are present in valid JSON output.

---

## 4. Why the Fixes Are Correct & Preserve Strictness

- **Real Runtime Readiness Checks Remain Strict**: `resolve_spark_paths`, `inspect_spark_runtime_status`, `resolve_operational_topics`, and `inspect_streaming_prerequisites` were **not** weakened or modified. When real JARs are missing on disk, `inspect_spark_runtime_status` and `inspect_streaming_prerequisites` still return `ready=False` / `streaming_jars_ready=False` and report missing filenames accurately.
- **No Test Skipping or Marker Abuse**: All four previously failing tests remain enabled in the offline CI suite; the `17` Spark/live-Kafka/live-Ollama integration tests remain cleanly separated under `spark`, `kafka_live`, and `ollama_live` markers.
- **Real Production Bugs Fixed**: Both the `OllamaStatus.status_message` attribute mismatch (`health.py`) and Rich wrapping breaking `--json` output (`cli.py`) were genuine production defects surfaced by offline CI.

---

## 5. Validation Results

### 5.1 Focused Tests
Ran individually with `pytest -q` (using project `src/` on `PYTHONPATH`):
- `tests/test_phase7a_spark_iceberg.py::test_spark_config_loaded_and_paths_resolved`: **`1 passed`** (`20.42s`)
- `tests/test_phase7a_spark_iceberg.py::test_java_and_runtime_diagnostics`: **`1 passed`** (`11.93s`)
- `tests/test_phase7b_kafka_spark_streaming.py::test_topic_subscription_and_dlq_exclusion`: **`1 passed`** (`11.90s`)
- `tests/test_phase8_health_checks.py::test_cli_health_json_command`: **`1 passed`** (`8.63s`)
- `tests/test_phase8_health_checks.py::test_unified_health_checks_cover_all_14_components_and_disk_warning`: **`1 passed`** (`28.87s`)

### 5.2 Complete Offline CI Suite
Command: `pytest -m "not spark and not kafka_live and not ollama_live" -v`
- Result: **`100 passed, 17 deselected in 765.70s (0:12:45)`** (`0` failures, `0` skipped).

### 5.3 Lint & Configuration Checks
- **Ruff (`ruff check src tests scripts`)**: **`All checks passed!`**
- **YAML Configuration Validation (`load_config()`)**: **`CONFIG_OK: ['customers_ingestion', 'orders_ingestion', 'daily_revenue_mart']`**

---

## 6. Remaining Limitations

1. Live Spark/Iceberg (`-m spark`), live Kafka KRaft (`-m kafka_live`), and live Ollama (`-m ollama_live`) integration tests (`17` tests total) remain intentionally excluded from GitHub Actions offline CI because the runner lacks local Spark/Kafka/Iceberg JAR caches, Docker Kafka broker state, and local Ollama models.
2. Changes are staged locally in the working tree only; they have not yet been committed or pushed to GitHub.
