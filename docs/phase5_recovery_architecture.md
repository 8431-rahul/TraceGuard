# TraceGuard — Phase 5: Intelligent Recovery, Human-Approved Execution & Historical Replay

## 1. Recovery Architecture & Safety Principle

**AI IS ADVISORY. THE RECOVERY ENGINE IS DETERMINISTIC. HUMAN APPROVAL IS REQUIRED.**

Phase 5 introduces deterministic, human-authorized pipeline recovery and historical data replay under [`src/traceguard/recovery/`](../src/traceguard/recovery/) without relying on Ollama, cloud orchestrators, Spark, Kafka, or Airflow:

```text
Incident (SQLite) + Optional Read-Only AI Advisory (Phase 4)
        |
        v
RecoveryPlanner  <--  15 Mandatory Preconditions + Allowlisted Registry
        |
        v  (Deterministic SHA-256 plan_hash + TTL expiration)
DryRunEngine (DRY_RUN_ONLY, zero business file mutation)
        |
        v
ApprovalManager ("APPROVE PLAN <PLAN_ID>", local operator label, single-use)
        |
        v
RecoveryExecutor (Lease Lock + Idempotency Key + TOCTOU Revalidation)
        |
        +---> BackupAndPromotionManager (data/recovery/backups/<exec_id>/)
        |
        +---> HistoricalReplayEngine / VersionRestoreService (data/recovery/staging/<exec_id>/)
        |
        +---> ReconciliationEngine (DataQualityEngine + Schema + PK + DuckDB Gold Join)
        |
        v  (ONLY if PASSED/VALIDATED/PARTIAL)
Atomic Promotion via os.replace() + Rollback on Failure + Incident RECOVERED Transition
```

---

## 2. Supported Allowlisted Recovery Actions

Registered explicitly in [`src/traceguard/recovery/registry.py`](../src/traceguard/recovery/registry.py). Unregistered or arbitrary actions are rejected with `RECOVERY_NOT_SUPPORTED`:

| Action | Risk | Mutates Data | Description |
| :--- | :---: | :---: | :--- |
| `RETRY_PIPELINE` | `MEDIUM` | YES | Re-runs pipeline and downstream chain inside isolated staging, validates, reconciles, and atomically promotes. |
| `REPLAY_FROM_RAW` | `MEDIUM` | YES | Reprocesses from immutable raw CSV (`data/raw/*.csv`, full or supported historical window) in staging, validates, and promotes. |
| `REPROCESS_DOWNSTREAM` | `MEDIUM` | YES | Executes downstream dependent pipelines in topological order after verifying upstream Silver outputs are valid. |
| `RESTORE_PREVIOUS_VALID_VERSION` | `HIGH` | YES | Restores a prior `VALID` dataset version whose physical artifact and SHA-256 fingerprint verify on disk. |
| `REVALIDATE_DATASET` | `LOW` | NO | Runs `DataQualityEngine` & reconciliation read-only over an active Parquet/CSV dataset. |
| `RECONCILE_OUTPUT` | `LOW` | NO | Compares active outputs against recorded baselines, uniqueness rules, and Gold DuckDB join invariants read-only. |

---

## 3. Unsupported Recovery Cases (`MANUAL_INTERVENTION_REQUIRED` / `RECOVERY_NOT_SUPPORTED`)

TraceGuard never fabricates fixes for non-recoverable failures:

- **Missing Raw Source CSV**: If `data/raw/*.csv` is missing, recovery plans mark `MANUAL_INTERVENTION_REQUIRED` rather than synthesizing missing records.
- **Raw Schema Drift / Corrupt Source Column Types**: If the immutable raw source itself contains unexpected columns, missing required columns, or unparseable column types against `quality_rules.yaml`, `source_schema_matches_config` fails with `MANUAL_INTERVENTION_REQUIRED`.
- **Unverifiable Physical Backups / Artifacts**: If `RESTORE_PREVIOUS_VALID_VERSION` targets a version whose physical artifact is missing or whose SHA-256 `content_fingerprint` does not match `lineage_dataset_versions`, restoration is blocked (`MANUAL_INTERVENTION_REQUIRED`).
- **Partial Window Replay on `customers_ingestion`**: Because `customers_ingestion` produces a single monolithic customer snapshot (`customers.parquet`) without mergeable historical event partitions, requesting `replay_window_start`/`end` on `customers_ingestion` returns `RECOVERY_NOT_SUPPORTED`.
- **Simulated Telemetry Provenance**: Incidents tagged with `execution_provenance=SIMULATED_TELEMETRY` cannot mutate live business outputs (`RECOVERY_NOT_SUPPORTED`).

---

## 4. Precondition Validation & TOCTOU Protection

Implemented in [`src/traceguard/recovery/preconditions.py`](../src/traceguard/recovery/preconditions.py). Both planning and pre-execution revalidation verify 15 conditions: incident existence & eligibility, allowlisted action, registered pipeline & acyclic dependencies, raw source presence & schema conformance, required upstream Silver inputs, version & artifact verification, approved storage paths (`ensure_approved_storage_path`), provenance support, disk space (`>= 20 MB`), absence of active concurrency locks, and source/schema fingerprint stability. If source or schema fingerprints drift between planning and approval/execution, the plan transitions to `STALE` and cannot proceed.

---

## 5. Dry-Run Workflow (`DRY_RUN_ONLY`)

Implemented in [`src/traceguard/recovery/dry_run.py`](../src/traceguard/recovery/dry_run.py). Dry runs revalidate preconditions against current disk fingerprints, inspect topological downstream dependencies, list current dataset versions, backup targets, and potentially modified files, and record a `DRY_RUN_ONLY` audit record (`recovery_dry_runs`) with zero filesystem changes to raw, Bronze, Silver, or Gold layers.

---

## 6. Explicit Human Approval & Immutable Plan Hashing

- **Plan Hashing (`planner.py`)**: Every plan carries a deterministic SHA-256 `plan_hash` over `(incident_id, recovery_action, affected_pipeline, affected_datasets, execution_order, input_dataset_versions, expected_output_datasets, target_restore_version_id, replay_window_start, replay_window_end, source_fingerprints, schema_fingerprints, config_hash, steps)`.
- **Approval (`approval.py`)**: Operator must enter the exact confirmation phrase `APPROVE PLAN <PLAN_ID>` alongside an `operator_label`. Because local TraceGuard has no external authentication/SSO service, approvals explicitly set `identity_authenticated=False`.
- **Single-Use & Expiry Guards**: Approvals expire at `expiration_timestamp`, become `INVALIDATED` on hash mismatch or fingerprint drift, and become `CONSUMED` once executed. Executing the same approval or plan a second time raises `ApprovalError` / `RecoveryExecutionError` (enforced via unique `idempotency_key` in `recovery_executions`).

---

## 7. Staging, Backups, Atomic Promotion & Rollback

Implemented in [`src/traceguard/recovery/restore.py`](../src/traceguard/recovery/restore.py) and [`src/traceguard/recovery/replay.py`](../src/traceguard/recovery/replay.py):

1. Pre-existing Bronze, Silver, Gold, and Quarantine files are copied into `data/recovery/backups/<execution_id>/` (`PRE_RECOVERY_BACKUP` in `recovery_artifacts`).
2. Pipelines execute in `data/recovery/staging/<execution_id>/layers/` without modifying active layers.
3. Quality checks and reconciliation run **in staging** before promotion; failures mark `VALIDATION_FAILED` while leaving active datasets untouched and staged outputs preserved for forensics.
4. Validated outputs are copied to sibling temp files in target directories and swapped atomically via `os.replace()`. If promotion raises mid-swap, `rollback_from_backups()` restores prior verified backup files and marks `ROLLED_BACK`.
5. Promoted `VALID` datasets are archived as immutable snapshots in `data/recovery/artifacts/` so future restorations always have verifiable artifacts.
6. Lease-based concurrency locks (`recovery_locks` with `expires_at` TTL) limit execution to 1 active recovery run at a time while automatically reaping expired leases after crashes.

---

## 8. Reconciliation & Incident State Transitions

- **Reconciliation (`reconciliation.py`)**: Validates record counts, schema fingerprints, null/duplicate rates, primary-key uniqueness, quality rules, baseline schema consistency (independent of Parquet byte ordering), and Gold DuckDB join totals (`transaction_count`, `daily_revenue`, `average_order_value`, date coverage) returning `VALIDATED`, `PARTIAL`, `VALIDATION_FAILED`, or `NOT_RUN`.
- **Incident Lifecycle (`audit.py`)**: Backward-compatible `incidents.recovery_state` tracks `OPEN`, `INVESTIGATION_COMPLETE`, `RECOVERY_PLANNED`, `AWAITING_APPROVAL`, `RECOVERY_RUNNING`, `RECOVERY_FAILED`, `RECOVERY_VALIDATION_FAILED`, `RECOVERED`, and `CLOSED` mapped safely to `incidents.incident_status` (`OPEN`/`ACKNOWLEDGED`/`RESOLVED`), preserving original incident descriptions and writing every transition to `recovery_audit_events`. Incidents transition to `RECOVERED` **only** after mutating recovery succeeds backup, validation, reconciliation, and atomic promotion.

---

## 9. Security Boundaries & AI Isolation

- LLM assistants never possess SQL write tools, shell execution, arbitrary file access, or auto-approval authority.
- AI investigation summaries serve purely as optional read-only advisories (`extract_ai_recovery_advisory`); `RecoveryPlanner` runs cleanly even when Ollama is offline.
- `ensure_approved_storage_path()` rejects any path traversal outside registered `data/` subdirectories.

---

## 10. Windows PowerShell CLI & Dashboard Section I

```powershell
traceguard recovery actions
traceguard recovery plan --incident inc-5d8ca51dcb --action REPLAY_FROM_RAW
traceguard recovery inspect --plan <plan_id>
traceguard recovery dry-run --plan <plan_id>
traceguard recovery validate --plan <plan_id>
traceguard recovery approve --plan <plan_id> --operator "demo-operator"
traceguard recovery execute --plan <plan_id>
traceguard recovery status --execution <execution_id>
traceguard recovery history --incident inc-5d8ca51dcb
traceguard recovery versions --dataset silver.orders
traceguard recovery restore-plan --dataset silver.orders --version <version_id> --incident inc-5d8ca51dcb
```

Dashboard **Section I (Intelligent Recovery Center)** separates Overview, Plan Builder, Dry-Run Preview, Explicit Phrase Approval, Step Execution, Restorable Versions Catalog, and Recovery Audit logs without any unrestricted one-click recovery shortcut.
