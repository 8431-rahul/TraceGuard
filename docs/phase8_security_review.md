# TraceGuard Phase 8C — Security Hardening Review

**Review Date**: 2026-12-18
**Scope**: Local network exposure, credentials, path traversal, SQL/identifier injection, log redaction, AI safety, and deterministic recovery controls across TraceGuard (`175` repository files scanned).

---

## 1. Localhost Service & Network Binding Audit

| Service | Configured Binding | Enforcement Verified |
|---|---|---|
| Ollama Local AI (`config/ai.yaml`) | `http://127.0.0.1:11434` | `OllamaClient.__init__` rejects any scheme other than `http`/`https` and any hostname outside `{"127.0.0.1", "localhost", "::1"}`, disables proxy env inheritance (`_session.trust_env = False`), and enforces single concurrency (`Semaphore(1)`). |
| Apache Kafka KRaft (`docker-compose.kafka.yml`, `config/streaming.yaml`) | Host mapping `127.0.0.1:9092:9092`, `KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://127.0.0.1:9092"`, `bootstrap_servers: "127.0.0.1:9092"` | Only localhost connections are bound on the Windows host; `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` prevents unauthorized topic creation. |
| Apache Spark Driver (`src/traceguard/spark_engine/session.py`) | `spark.driver.host = 127.0.0.1`, `spark.driver.bindAddress = 127.0.0.1`, `spark.ui.enabled = false` | Spark driver does not bind external network interfaces or expose an open web UI. |

---

## 2. Secret & Credential Scan

- **Automated Scan Result**: Custom regex audit over `175` tracked files (`src/`, `config/`, `scripts/`, `tests/`, `docs/`, `docker-compose.kafka.yml`, `pyproject.toml`, `README.md`) for AWS keys (`AKIA...`), private keys, Bearer JWT tokens, GitHub PATs, and hardcoded password/API-key assignments reported **`TOTAL_MATCHES=0`**.
- **Repository Exclusions (`.gitignore`)**: `.env`, `.venv/`, `data/`, `logs/`, `models/`, and `.cache/` are excluded from Git tracking.

---

## 3. Injection, Path Traversal & Deserialization Controls

1. **SQLite Parameterization & Safe Migrations (`src/traceguard/metadata/database.py`)**:
   - All operational, ML, lineage, AI, recovery, and streaming queries use parameterized `?` bindings.
   - `_apply_safe_migrations` strictly validates table and column names against `_SAFE_SQLITE_IDENT_RE` (`^[A-Za-z_][A-Za-z0-9_]*$`) before emitting `PRAGMA table_info` or `ALTER TABLE ... ADD COLUMN` DDL, and enables `PRAGMA busy_timeout = 5000;` + `PRAGMA foreign_keys = ON;`.
2. **Spark SQL Identifier Validation (`src/traceguard/spark_engine/config.py`)**:
   - Centralized `validate_spark_identifier()` enforces `^[A-Za-z_][A-Za-z0-9_]*$` per dotted segment (`max_parts=3`) across [snapshots.py](../src/traceguard/spark_engine/snapshots.py), [iceberg_catalog.py](../src/traceguard/spark_engine/iceberg_catalog.py), [schema_evolution.py](../src/traceguard/spark_engine/schema_evolution.py), [writer.py](../src/traceguard/spark_engine/writer.py), and [pipelines.py](../src/traceguard/spark_engine/pipelines.py), rejecting any quoted/semicolon/whitespace identifier passed via CLI or callers.
3. **Filesystem Containment & Overwrite Protection (`src/traceguard/storage/paths.py`, `src/traceguard/recovery/registry.py`, `src/traceguard/recovery/restore.py`)**:
   - Shared `validate_safe_subpath()` resolves paths canonically and blocks directory traversal (`..`) outside approved storage roots.
   - `Recovery` stages candidate outputs cleanly in `data/recovery/staging/`, saves pre-recovery backups in `data/recovery/backups/`, verifies SHA-256 content fingerprints, and promotes via atomic swap (`os.replace`).
4. **Configuration & Model Deserialization**:
   - All YAML parsing uses `yaml.safe_load` (`0` unsafe `yaml.load` calls).
   - Scikit-learn `.joblib` artifacts are written and loaded strictly from project-managed `models/anomaly_detection/` storage.

---

## 4. PII Redaction, Prompt-Injection Defense & AI Safety

- **Log Redaction (`src/traceguard/monitoring/logger.py`)**: Added `RedactingLogFilter` to both JSON file (`logs/traceguard.log`) and console stream handlers so emails, phone numbers, and API key/secret patterns are masked before persistence.
- **RAG Privacy Boundary (`src/traceguard/ai/evidence_collector.py`, `src/traceguard/ai/redaction.py`)**:
  - `IncidentEvidenceCollector` ingests only operational metadata (SQLite tables, structured logs, configs, docs) — raw business CSV/Parquet customer/order rows are **excluded** from the RAG index.
  - `redact_text()` masks emails, phone numbers, and credential patterns, and neutralizes prompt-injection delimiter markers (`<|system|>`, `<|assistant|>`, `[INST]`, `### SYSTEM:`) via `_INJECTION_MARKERS_RE`.
- **Advisory-Only AI Permissions (`config/ai.yaml`)**: `safety.read_only_mode = true`; the LLM cannot execute SQL writes, shell commands, Python code, file mutations, or pipeline restarts.

---

## 5. Recovery Authorization & Audit Boundaries

- `RecoveryPlan` computes an immutable SHA-256 `plan_hash` over action type, target pipeline/datasets, target version, and parameters; tampering marks the plan `STALE` and blocks approval.
- `ApprovalManager` (`src/traceguard/recovery/approval.py`) enforces exact confirmation phrase `APPROVE PLAN <plan_id>`, rejects expired plans (`EXPIRED`), blocks re-use of `CONSUMED` single-use approvals, and re-runs mandatory preconditions prior to approval.
- **Local Identity Limitation**: Local execution sets `identity_authenticated=False` cleanly in `ApprovalRecord`; production multi-user environments would integrate OIDC/RBAC identity assertions on top of this engine.
