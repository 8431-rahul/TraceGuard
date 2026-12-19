# TraceGuard — Phase 4.1: RAG Retrieval Optimization, AI Performance & Investigation Quality

## 1. Initial Phase 4 Baseline Performance

Before Phase 4.1 optimization, the deterministic Phase 4 benchmark (`traceguard ai evaluate`) and live local Ollama testing reported:

- **Offline Deterministic RAG Benchmark (6 scenarios)**:
  - Average Recall@K: `0.861` (`upstream_dependency_failure: 0.667`, `incomplete_business_dataset: 0.500`)
  - Average Precision@K: `0.388` (`incomplete_business_dataset: 0.167`, `upstream_dependency_failure: 0.286`, `schema_drift: 0.375`)
  - Incident Filter Accuracy: `1.000`
  - Schema Validity Rate: `1.000`
  - Citation Validity Rate: `1.000`
  - Unsupported Claim Rate: `0.000`
- **Live Local `qwen3:4b` Investigation (`inv-b258e236bb` on `inc-5d8ca51dcb`)**:
  - Total Duration: `468.85s` on CPU-only laptop (`16 GB RAM`, `size_vram: 0`)
  - Throughput: `~11–15 prompt tok/s`, `~1.7–2.9 gen tok/s`
  - Prompt volume: `~2,400–2,900` tokens when 8 verbose chunks were packed into prompt context.

---

## 2. Retrieval Quality & Ranking Changes

Implemented in [`src/traceguard/ai/retriever.py`](../src/traceguard/ai/retriever.py), [`src/traceguard/ai/evidence_collector.py`](../src/traceguard/ai/evidence_collector.py), and [`config/ai.yaml`](../config/ai.yaml):

1. **9-Tier Evidence-Type Weighting**: Configured explicit ranking priors (`evidence_type_weights`) prioritizing direct operational evidence (`INCIDENT > PIPELINE_RUN > QUALITY_RESULT > ML_ANOMALY > LINEAGE > DATASET_VERSION > LOG_EVENT > HISTORICAL_RESOLUTION > PIPELINE_CONFIGURATION > APPLICATION_DOCUMENTATION`).
2. **Exact Metadata & Provenance Boosts**:
   - `exact_incident_boost: 0.025`
   - `exact_run_boost: 0.020` (targeting the incident's own run via `is_target_run` / `run_id`)
   - `dataset_match_boost: 0.012` (derived from `pipelines.yaml` dataset + bronze/silver/gold IDs stored in `metadata["dataset_ids"]`)
   - `pipeline_match_boost: 0.008`
3. **Generic Documentation Suppression**: Multiplies lexical/semantic RRF contributions on `APPLICATION_DOCUMENTATION` and `PIPELINE_CONFIGURATION` by `doc_penalty_multiplier: 0.35`, preventing general docs from crowding out direct failure diagnostics.
4. **Per-Evidence-Type Caps (`max_docs_per_evidence_type`)**: Bounds how many chunks each document type can occupy in final context (`INCIDENT: 1`, `PIPELINE_RUN: 1`, `QUALITY_RESULT: 2`, `ML_ANOMALY: 1`, `LINEAGE: 1`, `DATASET_VERSION: 1`, `HISTORICAL_RESOLUTION: 1`, `LOG_EVENT: 1`, `PIPELINE_CONFIGURATION: 1`, `APPLICATION_DOCUMENTATION: 1`).
5. **Cross-Incident Run Isolation Fix**: Historical same-pipeline runs are now stored with per-incident `hist_run:{incident_id}:{run_id}` doc keys (`HISTORICAL_RESOLUTION`) instead of sharing canonical `run:{run_id}` ownership across incidents on `orders_ingestion` and `daily_revenue_mart`.

---

## 3. Evidence-Type-Specific Chunking

Implemented in [`src/traceguard/ai/document_processor.py`](../src/traceguard/ai/document_processor.py):

- Added `per_type_target_tokens` overrides inside `AIChunkingSettings` (defaulting `INCIDENT: 450`, `PIPELINE_RUN: 420`, `QUALITY_RESULT: 380`, `LINEAGE: 440`, `DATASET_VERSION: 350`, `ML_ANOMALY: 340`, `APPLICATION_DOCUMENTATION: 300`).
- Added `_group_atomic_blocks()` so multi-line diagnostic units (`- check=`, `- asset=`, `- version=`, `Execution Metadata:`, `Recorded Evidence Payload:`) are kept intact rather than torn mid-record.
- Added SHA-256 segment deduplication (`deduplicate_chunks: true`) while preserving `evidence_id` and incremental cache hashes.

---

## 4. Budget-Driven Context Optimization

Implemented in [`src/traceguard/ai/context_builder.py`](../src/traceguard/ai/context_builder.py):

- Replaced fixed top-8 assembly with explicit evidence-budget tracking (`final_context_documents: 6`, `context_char_budget: 4500`, `max_single_block_chars: 520`).
- Guarantees inclusion of core operational proof (`CORE_GUARANTEED`: `INCIDENT`, target `PIPELINE_RUN`, `QUALITY_RESULT`, direct `LINEAGE`) before admitting `HIGH_RANKED_OPERATIONAL` and `SUPPORTING_REFERENCE` hits.
- Emits structured `ContextSelectionDecision` records (`INCLUDED` / `DROPPED_BUDGET` / `DROPPED_TYPE_CAP` / `DROPPED_DUPLICATE`) and `ContextStats` (`prompt_chars`, `prompt_token_estimate`, `budget_utilization_pct`, `selection_by_type`).

---

## 5. 10-Stage Performance Profiling & CPU Configuration

Implemented across [`src/traceguard/ai/ollama_client.py`](../src/traceguard/ai/ollama_client.py), [`src/traceguard/ai/investigator.py`](../src/traceguard/ai/investigator.py), and SQLite table `ai_investigation_metrics` in [`src/traceguard/metadata/ai_repository.py`](../src/traceguard/metadata/ai_repository.py):

1. `evidence_collection_ms`
2. `document_processing_ms`
3. `embedding_generation_ms`
4. `keyword_retrieval_ms` (FTS5)
5. `vector_retrieval_ms` (NumPy cosine)
6. `ranking_ms`
7. `context_construction_ms`
8. `llm_generation_ms` (including Ollama native `prompt_eval_count`, `eval_count`, `load_duration`, `tokens_per_second`)
9. `response_validation_ms`
10. `total_investigation_ms`

- **Model Configuration**: Retains `qwen3:4b` as the configured local LLM (`max_context_tokens: 8192`, `max_output_tokens: 900`, `temperature: 0.1`, `request_timeout_seconds: 600`, `max_concurrency: 1`) and `nomic-embed-text` for embeddings.
- Added `compare_installed_local_models` (`traceguard ai compare-models`) for benchmarking already-installed Ollama models without automatically downloading new models.

---

## 6. Evaluation Methodology (Offline Deterministic vs Live Ollama)

Offline deterministic evaluation (`traceguard ai evaluate`) and optional real-model evaluation (`traceguard ai evaluate --live`) are strictly separated and stored independently in `rag_evaluation_runs`:

- **Offline Deterministic Suite (`6 scenarios`)**: Uses `OfflineDeterministicOllamaClient` and hashed embeddings inside isolated temporary workspaces to verify retrieval Precision@K, Recall@K, strict incident isolation, schema parsing, and citation checking quickly in automated suites.
- **Live Local Ollama Suite (`3 representative scenarios`)**: Runs end-to-end against `nomic-embed-text` and `qwen3:4b` across `duplicate_burst`, `schema_drift`, and `upstream_dependency_failure` with predefined ground-truth expected document types and full stage-timing profiling.

---

## 7. Measured Before & After Results

### Offline Deterministic RAG Benchmark (6 Scenarios)

| Metric | Phase 4 (Before) | Phase 4.1 (After) |
| :--- | :---: | :---: |
| Average Recall@K | `0.861` | **`1.000`** |
| Average Precision@K | `0.388` | **`0.483`** |
| Incident Filter Accuracy | `1.000` | `1.000` |
| Schema Validity Rate | `1.000` | `1.000` |
| Citation Validity Rate | `1.000` | `1.000` |
| Unsupported Claim Rate | `0.000` | `0.000` |

Scenario breakdown (`Phase 4.1` offline): `duplicate_burst` (`1.000 / 0.500`), `schema_drift` (`1.000 / 0.500`), `null_spike` (`1.000 / 0.500`), `volume_drop` (`1.000 / 0.500`), `upstream_dependency_failure` (`1.000 / 0.500`), `incomplete_business_dataset` (`1.000 / 0.400`), avg duration `0.43s`.

### Live Local Ollama 3-Scenario Benchmark (`traceguard ai evaluate --live`, Model=`qwen3:4b`)

| Scenario | Recall@K | Precision@K | FilterOK | Citation | SchemaOK | Duration (s) | Bottleneck |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `duplicate_burst` | `1.000` | `0.500` | YES | `1.000` | YES | `164.51` | `llm_generation` |
| `schema_drift` | `1.000` | `0.500` | YES | `1.000` | YES | `137.51` | `llm_generation` |
| `upstream_dependency_failure` | `1.000` | `0.500` | YES | `1.000` | YES | `254.24` | `llm_generation` |
| **Live Average / Aggregate** | **`1.000`** | **`0.500`** | **`1.000`** | **`1.000`** | **`1.000`** | **`185.42s`** | **`llm_generation`** |

*(Aggregate Unsupported Claim Rate: `0.000` across all 3 live scenarios. Phase 4 single live run baseline before Phase 4.1 was `468.85s`.)*

### Workspace Profiled Investigation Breakdown (`inv-92aeb2f421` on `inc-5d8ca51dcb`)

- **Retrieved Context (`K=6`)**: Ranked strictly operational evidence (`E001 INCIDENT [0.1418]`, `E002 PIPELINE_RUN [0.1323]`, `E013 LINEAGE [0.1258]`, `E006 QUALITY_RESULT [0.1230]`, `E012 ML_ANOMALY [0.1185]`, `E014 DATASET_VERSION [0.0890]`); `ctx_util=89.8%`, `prompt_token_estimate=1010`, `generated_token_count=445`, `embedding_cache_hits=28`.
- **Stage Latency**:
  - `evidence_collection_ms`: `85.46 ms`
  - `document_processing_ms`: `199.77 ms`
  - `embedding_generation_ms`: `0.00 ms` (100% cache hit)
  - `keyword_retrieval_ms`: `10.22 ms`
  - `vector_retrieval_ms`: `121.37 ms`
  - `ranking_ms`: `0.59 ms`
  - `context_construction_ms`: `0.36 ms`
  - `response_validation_ms`: `32.98 ms`
  - `llm_generation_ms`: `3680402.51 ms` (CPU contention/throttling during long background task; normal uncontended live runs measured `137.51s – 254.24s`).

---

## 8. Remaining Bottlenecks & Limitations

- **Actual Bottleneck Identified**: Non-LLM RAG stages combined (`evidence collection + chunking + cache check + FTS5 + vector search + ranking + context build + verification`) execute in **`~451 ms` (< 0.5 seconds)**. Over `99.9%` of end-to-end latency is CPU-bound autoregressive token generation (`llm_generation`) inside Ollama `qwen3:4b` without dedicated GPU VRAM (`size_vram: 0`), which is sensitive to laptop thermal/memory contention (`0.12 – ~2.9 tok/s`).
- **Precision@K Interpretation**: Even when all core ground-truth doc types (`3`) are placed at Ranks 1–3, Precision@K with `K=6` caps at `0.500` because the remaining 3 slots intentionally include supporting context (`ML_ANOMALY`, `DATASET_VERSION`, `HISTORICAL_RESOLUTION`) useful to operators.
- **No Production Accuracy Claims**: Evaluation results remain limited to synthetic local incident scenarios; AI remains strictly read-only until Phase 5 recovery planning.
