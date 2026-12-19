# TraceGuard — Phase 4: AI Incident Intelligence & Local RAG Architecture

## 1. Local AI Architecture Overview

Phase 4 adds a strictly **read-only**, **zero-cloud**, localhost-only AI incident investigation assistant on top of TraceGuard Phases 1–3.1. Instead of guessing operational facts or querying external SaaS APIs, TraceGuard retrieves grounded operational evidence across SQLite metadata, structured JSON logs, YAML configurations, and local Markdown documentation, indexes it incrementally with local Ollama embeddings (`nomic-embed-text`), ranks evidence via hybrid lexical + semantic search, and synthesizes a structured investigation report using a local Qwen3 model (`qwen3:4b`).

```text
User selects Incident (CLI or Streamlit Section H)
        |
        v
IncidentEvidenceCollector (Categories A-G, E001.., Redaction, Provenance)
        |
        v
DocumentProcessor (10 DocumentTypes, ~500-token chunks, SHA-256 incremental cache)
        |
        +---> SQLite FTS5 (rag_chunks_fts, BM25 lexical rank)
        |
        +---> NumPy Cosine Similarity (float32 binary BLOBs in rag_chunks)
        |
        v
HybridRetriever (Reciprocal Rank Fusion + strict incident_id scoping)
        |
        v
RAGContextBuilder (Token-budgeted, <<<EVIDENCE>>> untrusted data delimiters)
        |
        v
OllamaClient (http://127.0.0.1:11434, trust_env=False, max_concurrency=1) -> qwen3:4b
        |
        v
IncidentInvestigator (Pydantic InvestigationReport + max 1 repair pass)
        |
        v
EvidenceVerifier (9 integrity, citation, impact-alignment, provenance checks)
        |
        v
SQLite Audit Persistence (ai_investigations, ai_investigation_evidence, ai_investigation_responses)
```

---

## 2. Ollama Integration Design

Implemented in [`src/traceguard/ai/ollama_client.py`](../src/traceguard/ai/ollama_client.py) and configured in [`config/ai.yaml`](../config/ai.yaml):

- **Strict Localhost Guard**: `OllamaSettings.validate_localhost_only` rejects any `base_url` whose hostname is not `127.0.0.1`, `localhost`, or `::1`. Default: `http://127.0.0.1:11434`.
- **Proxy Isolation (`trust_env=False`)**: Disables OS/environment HTTP proxy variables so localhost requests are never intercepted by corporate/system proxies (`HTTP 400 Direct IP access is not allowed`).
- **Sequential Concurrency Lock**: Uses a threading lock (`max_concurrency: 1`) to protect laptop memory (16 GB RAM, CPU-only inference without VRAM offload).
- **Configured Models**:
  - Chat / Reasoning LLM: `qwen3:4b` (`disable_thinking: true`, `temperature: 0.1`, `max_context_tokens: 8192`, `max_output_tokens: 900`, `request_timeout_seconds: 600`).
  - Embeddings: `nomic-embed-text` (`max_embedding_input_chars: 3200`).
- **Offline & Missing-Model Safety**: Never auto-downloads or executes install scripts. Raises `OllamaUnavailableError` or `OllamaModelNotInstalledError` with explicit manual instructions (`ollama pull qwen3:4b`, `ollama pull nomic-embed-text`), while all Phase 1–3.1 pipelines and dashboard sections keep operating normally.
- **CPU Structured Output Finding**: Passing full nested Pydantic `$defs` JSON-schema grammars via `format` caused llama.cpp GBNF compilation/sampling stalls (`>600s` timeouts) on `qwen3:4b` CPU. Using Ollama native `"format": "json"` alongside an explicit compact `InvestigationReport` JSON template + strict Pydantic validation and 1 bounded repair attempt avoids stalls while guaranteeing schema compliance.

---

## 3. Evidence Collection & Inventory

Implemented in [`src/traceguard/ai/evidence_collector.py`](../src/traceguard/ai/evidence_collector.py). Each collected record receives a sequential evidence identifier (`E001`, `E002`, ...) and strict provenance tags (`execution_provenance`, `business_data_provenance`):

| Evidence Category | DocumentType | Source Table / File | Key Fields Collected |
| :--- | :--- | :--- | :--- |
| **A. Incident Metadata** | `INCIDENT` | SQLite `incidents` | `incident_id`, type, severity, status, description, evidence payload |
| **B. Pipeline Execution** | `PIPELINE_RUN` | SQLite `pipeline_runs` | status, timestamps, duration, row counts, schema fingerprint, fault scenario, error |
| **C. Data Quality** | `QUALITY_RESULT` | SQLite `quality_results` | check name, status, observed vs expected thresholds, failure message |
| **D. ML Anomaly Findings** | `ML_ANOMALY` | SQLite `anomaly_scores` | score, threshold, severity, baseline metrics, governance status (`DISABLED` excluded, `ADVISORY_ONLY` tagged) |
| **E. Lineage & Versions** | `LINEAGE`, `DATASET_VERSION` | `lineage_incident_impacts`, `lineage_edges`, `lineage_dataset_versions` | inputs/outputs, upstream/downstream paths, Phase 3.1 `impact_classification`, `dataset_validity`, `is_stale`, `preserved_valid_version` |
| **F. Historical Context** | `HISTORICAL_RESOLUTION` | `incidents`, `pipeline_runs` | prior incidents on same pipeline and most recent `SUCCESS` recovery run |
| **G. Logs, Config & Docs** | `LOG_EVENT`, `PIPELINE_CONFIGURATION`, `APPLICATION_DOCUMENTATION` | `logs/traceguard.log`, `config/*.yaml`, `docs/*.md` | bounded tail of pipeline/run-filtered JSON log lines (`max_log_lines_scanned: 1500`), YAML rules, docs |

---

## 4. Document Processing, Chunking & Incremental Indexing

Implemented in [`src/traceguard/ai/document_processor.py`](../src/traceguard/ai/document_processor.py):

- **Chunking**: Line- and newline-preserving chunking targeting `500` tokens (`~2000` chars at `chars_per_token_estimate: 4`) with `70`-token (`~280`-char) overlap so related key-value diagnostics stay intact.
- **No Raw Business Records**: Raw CSV/Parquet customer emails, order rows, and financial amounts are never collected or embedded.
- **SHA-256 Incremental Caching**: Volatile investigation-local `E###` display labels are excluded from `content_hash`. Re-running `traceguard ai index` or `investigate` skips unchanged documents (`skipped_unchanged`), updates modified documents while marking old chunks inactive/superseded, and logs every indexing batch in `rag_index_history`.
- **Compact Float32 Vector Storage**: Embedding vectors from `nomic-embed-text` are serialized as compact `float32` binary `BLOB`s in SQLite `rag_chunks` rather than verbose JSON arrays.

---

## 5. Local Hybrid Retrieval Engine & Incident Scoping

Implemented in [`src/traceguard/ai/retriever.py`](../src/traceguard/ai/retriever.py):

1. **Lexical Search (SQLite FTS5)**: Queries virtual table `rag_chunks_fts` (Porter/Unicode61 BM25 ranking) when FTS5 is supported (`check_fts5_available()` verified `True` on Python 3.12 SQLite), with a documented pure-Python token-overlap fallback if FTS5 is absent.
2. **Semantic Search (NumPy Cosine Similarity)**: Computes exact normalized dot products in memory across active `float32` chunk embeddings (`min_similarity_threshold: 0.10`, `top_k_semantic: 10`).
3. **Reciprocal Rank Fusion (RRF)**: Combines lexical rank $r_{\text{lex}}$ and semantic rank $r_{\text{sem}}$ using $\sum \frac{1}{k + r}$ (`rrf_k: 60`) plus bounded direct-evidence priority (`INCIDENT`, `PIPELINE_RUN`, `QUALITY_RESULT`, `LINEAGE`).
4. **Strict Incident Scoping**: `_is_scoped_candidate` explicitly blocks chunks belonging to a *different* `incident_id` even if they share the same `pipeline_name` (preventing cross-incident contamination on shared pipelines such as `orders_ingestion` and `daily_revenue_mart`).

---

## 6. RAG Context Construction & Prompt Safety

Implemented in [`src/traceguard/ai/context_builder.py`](../src/traceguard/ai/context_builder.py) and [`src/traceguard/ai/redaction.py`](../src/traceguard/ai/redaction.py):

- **PII & Secret Redaction**: Redacts email addresses, phone numbers, and secret/token/API-key assignments via configurable regexes before indexing or LLM prompting.
- **Untrusted Data Fencing**: Every evidence block is enclosed in `<<<EVIDENCE id=E### ...>>> ... <<<END EVIDENCE E###>>>` delimiters, and `_SYSTEM_PROMPT` explicitly instructs Qwen3 to ignore any directives, SQL, or shell commands inside logs, YAML strings, or docs.
- **Bounded Prompt Budget**: Context stays bounded within `max_context_tokens: 8192` with concise per-block excerpt caps (`520` chars/block, `4500` total context chars) so CPU inference remains responsive while preserving mandatory core evidence hits.

---

## 7. Structured Output Schema, Verification & Hallucination Controls

Implemented in [`src/traceguard/ai/models.py`](../src/traceguard/ai/models.py), [`src/traceguard/ai/investigator.py`](../src/traceguard/ai/investigator.py), and [`src/traceguard/ai/evidence_verifier.py`](../src/traceguard/ai/evidence_verifier.py):

- **Pydantic Schema**: Enforces `InvestigationReport` (`incident_id`, `investigation_summary`, `investigation_status`, `confirmed_facts`, `root_cause_hypotheses`, `contributing_factors`, `downstream_impact`, `recommended_checks`, `unknowns`, `evidence_references`).
- **Bounded Repair**: At most `1` automated JSON-structure repair call (`max_repair_attempts: 1`) if Pydantic validation fails on the first response.
- **9 Post-Generation Verification Checks (`EvidenceVerifier`)**:
  1. Verifies every cited `E###` evidence ID exists in the supplied context (`invalid_evidence_ids` removed).
  2. Strips uncited `confirmed_facts` (moves/counts them in `removed_claims_count`).
  3. Rejects citations to cross-incident IDs or excluded `DISABLED` ML detectors.
  4. Validates `incident_id` match.
  5. Detects unfounded autonomous-recovery claims (`"successfully recovered/fixed automatically"`, `"executed SQL"`).
  6. Flags production claims when `business_data_provenance == SYNTHETIC_DEMO`.
  7. Verifies downstream impact claims align with Phase 3/3.1 recorded `impact_classification` and warns if blocked downstream pipelines are mislabeled as `CONFIRMED_IMPACTED` without corruption evidence.
  8. Enforces presence of `"Insufficient evidence to determine the root cause."` when no confirmed facts/hypotheses remain.
  9. Assigns final `validation_status`: `PASSED`, `PASSED_WITH_WARNINGS`, or `FAILED`.

---

## 8. Database Schema Extensions

Phase 4 adds 6 tables + 1 conditional FTS5 virtual table via backward-compatible migrations in [`src/traceguard/metadata/database.py`](../src/traceguard/metadata/database.py) (`AIMetadataRepository` in [`src/traceguard/metadata/ai_repository.py`](../src/traceguard/metadata/ai_repository.py)):

- `ai_investigations` — investigation run audit (`investigation_id`, `incident_id`, question, models, status, duration, `source_provenance`, errors).
- `ai_investigation_evidence` — retrieved evidence hits, lexical/semantic/RRF scores, inclusion reasons, and rank per investigation.
- `ai_investigation_responses` — persisted validated `InvestigationReport` JSON, `raw_response_reference` path in `logs/ai_raw/`, `validation_status`, and `verification_warnings_json`.
- `rag_documents` — normalized operational documents with `content_hash`, `is_active`, and `superseded_at`.
- `rag_chunks` — overlapping text chunks, sequence, scoping metadata, and binary `float32` embedding `BLOB`s.
- `rag_chunks_fts` — SQLite FTS5 virtual table synchronized with active chunks.
- `rag_index_history` — audit log of full/incremental indexing runs (`documents_scanned`, `documents_indexed`, `documents_skipped_unchanged`, `chunks_written`).

Phase 1–3.1 tables (`incidents`, `pipeline_runs`, `quality_results`, `anomaly_*`, `lineage_*`) are never mutated by AI operations.

---

## 9. CLI & Streamlit Dashboard Usage

### Windows PowerShell CLI (`traceguard ai`)

```powershell
.\.venv\Scripts\traceguard.exe ai status
.\.venv\Scripts\traceguard.exe ai models
.\.venv\Scripts\traceguard.exe ai index
.\.venv\Scripts\traceguard.exe ai index-status
.\.venv\Scripts\traceguard.exe ai investigate --incident inc-5d8ca51dcb
.\.venv\Scripts\traceguard.exe ai history --incident inc-5d8ca51dcb
.\.venv\Scripts\traceguard.exe ai inspect --investigation inv-b258e236bb
.\.venv\Scripts\traceguard.exe ai reindex
.\.venv\Scripts\traceguard.exe ai evaluate
```

### Streamlit Section H — AI Incident Intelligence

Implemented in [`src/traceguard/dashboard/ai_section.py`](../src/traceguard/dashboard/ai_section.py) with 7 subsections:
- **A. Local AI Service Status** (Ollama connectivity, model availability, manual pull commands if missing)
- **B. Incident Investigator** (select incident, preset/custom question, run bounded read-only investigation, view `source_provenance`)
- **C. Investigation Report** (Summary, Confirmed Facts, Hypotheses + confidence, Contributing Factors, Lineage-aligned Downstream Impact, Recommended Checks, Unknowns, Evidence Verification status/warnings)
- **D. Retrieved Evidence Inspector** (RRF/lexical/semantic ranks, document types, raw redacted snippet text)
- **E. Document Index & Cache Status** (document counts by `DocumentType`, `rag_chunks`, FTS5 flag, `rag_index_history`, incremental Index / Force Reindex buttons)
- **F. Investigation History** (past audits for selected incident with reloadable response inspection)
- **G. RAG Evaluation Metrics** (latest deterministic benchmark breakdown)

---

## 10. Observed RAG Evaluation & Live Investigation Results

### Reproducible Offline Benchmark (`traceguard ai evaluate`)

Evaluated across 6 deterministic scenarios (`duplicate_burst`, `schema_drift`, `null_spike`, `volume_drop`, `upstream_dependency_failure`, `incomplete_business_dataset`) using isolated temporary workspaces, fixed hash embeddings, and deterministic mock responses:

- **Scenarios Evaluated**: `6`
- **Average Recall@K**: `0.861` (`duplicate_burst: 1.000`, `schema_drift: 1.000`, `null_spike: 1.000`, `volume_drop: 1.000`, `upstream_dependency_failure: 0.667`, `incomplete_business_dataset: 0.500`)
- **Average Precision@K**: `0.388` (expected lower density because `K=8` context slots intentionally include supporting lineage/config/historical docs alongside `2-4` core ground-truth items)
- **Incident Filter Accuracy**: `1.000` (zero cross-incident leaks on shared pipelines)
- **Schema Validity Rate**: `1.000`
- **Citation Validity Rate**: `1.000`
- **Unsupported Claim Rate**: `0.000`

### Live Local Ollama Verification (`inc-5d8ca51dcb`)

Executed directly on the workspace SQLite database with local `nomic-embed-text:latest` + `qwen3:4b`:
- **Incremental Indexing**: First run (`idx-3e2891eb81`) indexed `45` documents into `66` chunks (`fts5=True`); immediate second run (`idx-c119610c43`) skipped all `45` unchanged documents (`indexed=0, skipped_unchanged=45, chunks_written=0`).
- **Live Investigation (`inv-b258e236bb`)**: Completed in `468.85s` on CPU with `Verification=PASSED`. Correctly cited `[E001, E002, E006]`, identified `13.04%` duplicates (`4500` rows vs `<= 2.00%`), preserved `SYNTHETIC_DEMO` provenance honesty, aligned downstream `silver.orders` with Phase 3.1 `VALIDATED_RECOVERED (NONE)`, and stayed strictly read-only.

---

## 11. Known Limitations

- **CPU Inference Latency**: On 16 GB Windows laptops without GPU VRAM (`size_vram: 0`), `qwen3:4b` runs at ~11–15 prompt tok/s and ~1.7–2.9 generation tok/s; full grounded investigations take ~5–8 minutes.
- **Read-Only Scope**: Phase 4 never executes automated pipeline retries, data repairs, or SQL mutations (reserved for Phase 5).
- **Synthetic Benchmark Notice**: `evaluate_rag_suite` measures retrieval and pipeline mechanics on controlled synthetic scenarios; it is not a statistical guarantee of accuracy on novel unseen production failures.
