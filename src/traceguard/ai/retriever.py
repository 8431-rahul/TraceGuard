"""Hybrid retrieval combining SQLite FTS5 keyword search, NumPy cosine similarity, & RRF."""

from __future__ import annotations

import re
import time
from typing import Any

import numpy as np

from traceguard.ai.document_processor import build_document_id
from traceguard.ai.models import EvidenceItem, RetrievalHit, RetrievalMetrics
from traceguard.ai.ollama_client import OllamaClient
from traceguard.config.loader import TraceGuardConfig
from traceguard.metadata.ai_repository import AIMetadataRepository, decode_embedding

_TOKEN_RE = re.compile(r"[A-Za-z0-9_.-]{2,}")


def _build_fts_query(query: str) -> str:
    tokens = _TOKEN_RE.findall(query)
    if not tokens:
        return ""
    unique: list[str] = []
    seen: set[str] = set()
    for tok in tokens[:16]:
        low = tok.lower()
        if low not in seen:
            seen.add(low)
            safe = tok.replace('"', "")
            unique.append(f'"{safe}"')
    return " OR ".join(unique)


def _fallback_lexical_score(query: str, text: str) -> float:
    q_tokens = {t.lower() for t in _TOKEN_RE.findall(query)}
    if not q_tokens:
        return 0.0
    t_tokens = {t.lower() for t in _TOKEN_RE.findall(text)}
    overlap = len(q_tokens & t_tokens)
    return float(overlap) / float(len(q_tokens))


class HybridRetriever:
    """Retrieves, scopes, ranks, and deduplicates evidence using FTS5 + vector search."""

    def __init__(
        self,
        config: TraceGuardConfig,
        repo: AIMetadataRepository,
        ollama: OllamaClient,
    ) -> None:
        self.config = config
        self.repo = repo
        self.ollama = ollama

    def _is_scoped_candidate(
        self,
        row: dict[str, Any],
        *,
        allowed_doc_ids: set[str],
        incident_id: str | None,
        related_pipelines: set[str],
    ) -> bool:
        row_inc = str(row.get("incident_id") or "")
        if incident_id and row_inc and row_inc != incident_id:
            return False
        if allowed_doc_ids and str(row.get("document_id") or "") in allowed_doc_ids:
            return True
        if incident_id and row_inc == incident_id:
            return True
        doc_type = str(row.get("document_type") or "")
        if doc_type in {"APPLICATION_DOCUMENTATION", "PIPELINE_CONFIGURATION"}:
            pname = row.get("pipeline_name")
            return not pname or pname in related_pipelines
        if related_pipelines and str(row.get("pipeline_name") or "") in related_pipelines:
            return True
        return False

    def retrieve(
        self,
        query: str,
        *,
        incident_id: str | None = None,
        run_id: str | None = None,
        pipeline_name: str | None = None,
        dataset_names: set[str] | None = None,
        related_pipelines: set[str] | None = None,
        collected_evidence: list[EvidenceItem] | None = None,
        query_embedding: list[float] | None = None,
        business_data_provenance: str | None = None,
    ) -> list[RetrievalHit]:
        """Execute FTS5 + NumPy cosine similarity retrieval and combine via evidence-aware RRF."""
        hits, _ = self.retrieve_with_metrics(
            query,
            incident_id=incident_id,
            run_id=run_id,
            pipeline_name=pipeline_name,
            dataset_names=dataset_names,
            related_pipelines=related_pipelines,
            collected_evidence=collected_evidence,
            query_embedding=query_embedding,
            business_data_provenance=business_data_provenance,
        )
        return hits

    def retrieve_with_metrics(
        self,
        query: str,
        *,
        incident_id: str | None = None,
        run_id: str | None = None,
        pipeline_name: str | None = None,
        dataset_names: set[str] | None = None,
        related_pipelines: set[str] | None = None,
        collected_evidence: list[EvidenceItem] | None = None,
        query_embedding: list[float] | None = None,
        business_data_provenance: str | None = None,
    ) -> tuple[list[RetrievalHit], RetrievalMetrics]:
        """Execute FTS5 + vector search + evidence-aware ranking and return stage timings."""
        ret_cfg = self.config.ai_config.retrieval
        emb_model = self.config.ai_config.ollama.embedding_model

        evidence_by_doc_id: dict[str, EvidenceItem] = {}
        inferred_datasets: set[str] = set(dataset_names or set())
        target_run_id = run_id
        if collected_evidence:
            for item in collected_evidence:
                evidence_by_doc_id[build_document_id(item)] = item
                if target_run_id is None and item.metadata.get("is_target_run") and item.run_id:
                    target_run_id = item.run_id
                for ds in item.metadata.get("dataset_ids") or []:
                    inferred_datasets.add(str(ds))
        if pipeline_name and pipeline_name in self.config.pipelines_config.pipelines:
            pcfg = self.config.pipelines_config.pipelines[pipeline_name]
            inferred_datasets.add(pcfg.dataset_name)
            inferred_datasets.add(f"bronze.{pcfg.dataset_name}")
            inferred_datasets.add(f"silver.{pcfg.dataset_name}")
            inferred_datasets.add(f"gold.{pcfg.dataset_name}")

        allowed_doc_ids = set(evidence_by_doc_id.keys())
        scope_pipes = set(related_pipelines or set())
        if pipeline_name:
            scope_pipes.add(pipeline_name)

        all_chunks = self.repo.list_indexed_chunks_with_embeddings(embedding_model=emb_model)
        if not all_chunks:
            all_chunks = self.repo.list_indexed_chunks_with_embeddings(embedding_model=None)
        if not all_chunks:
            return [], RetrievalMetrics()

        scoped_chunks = [
            c
            for c in all_chunks
            if self._is_scoped_candidate(
                c,
                allowed_doc_ids=allowed_doc_ids,
                incident_id=incident_id,
                related_pipelines=scope_pipes,
            )
            and (
                business_data_provenance is None
                or not c.get("metadata", {}).get("business_data_provenance")
                or c.get("metadata", {}).get("business_data_provenance")
                == business_data_provenance
            )
        ]
        if not scoped_chunks:
            scoped_chunks = [
                c
                for c in all_chunks
                if not (
                    incident_id
                    and str(c.get("incident_id") or "")
                    and str(c.get("incident_id") or "") != incident_id
                )
            ]
        if not scoped_chunks:
            return [], RetrievalMetrics()

        chunk_by_id = {str(c["chunk_id"]): c for c in scoped_chunks}

        # 1. Lexical Search (SQLite FTS5 when supported, otherwise token overlap fallback)
        t_lex0 = time.perf_counter()
        lexical_ranked: list[tuple[str, float]] = []
        fts_query = _build_fts_query(query)
        if self.repo.fts5_enabled and fts_query:
            fts_rows = self.repo.search_fts5(fts_query, limit=ret_cfg.top_k_lexical * 4)
            for row in fts_rows:
                cid = str(row["chunk_id"])
                if cid in chunk_by_id:
                    lexical_ranked.append((cid, float(row.get("lexical_score") or 0.0)))
        if not lexical_ranked:
            scored_lex = [
                (str(c["chunk_id"]), _fallback_lexical_score(query, str(c["chunk_text"])))
                for c in scoped_chunks
            ]
            scored_lex.sort(key=lambda pair: (-pair[1], pair[0]))
            lexical_ranked = [(cid, sc) for cid, sc in scored_lex if sc > 0.0]

        fts_candidates_count = len(lexical_ranked)
        lexical_ranked = lexical_ranked[: ret_cfg.top_k_lexical]
        lex_rank_map = {cid: idx + 1 for idx, (cid, _) in enumerate(lexical_ranked)}
        lex_score_map = dict(lexical_ranked)
        keyword_ms = round((time.perf_counter() - t_lex0) * 1000.0, 2)

        # 2. Semantic Vector Similarity (NumPy cosine over compact float32 BLOBs)
        t_vec0 = time.perf_counter()
        q_vec_list = (
            query_embedding
            if query_embedding is not None
            else self.ollama.embed_texts([query], model=emb_model, verify_model=False)[0]
        )
        q_arr = np.asarray(q_vec_list, dtype=np.float32)
        q_norm = float(np.linalg.norm(q_arr))
        semantic_scored: list[tuple[str, float]] = []
        if q_norm > 0.0:
            q_unit = q_arr / q_norm
            for c in scoped_chunks:
                vec = decode_embedding(c.get("embedding_vector"))
                if vec.size != q_unit.size or vec.size == 0:
                    continue
                v_norm = float(np.linalg.norm(vec))
                if v_norm == 0.0:
                    continue
                sim = float(np.dot(vec / v_norm, q_unit))
                if sim >= ret_cfg.min_similarity_threshold:
                    semantic_scored.append((str(c["chunk_id"]), sim))
        semantic_scored.sort(key=lambda pair: (-pair[1], pair[0]))
        vector_candidates_count = len(semantic_scored)
        semantic_ranked = semantic_scored[: ret_cfg.top_k_semantic]
        sem_rank_map = {cid: idx + 1 for idx, (cid, _) in enumerate(semantic_ranked)}
        sem_score_map = dict(semantic_ranked)
        vector_ms = round((time.perf_counter() - t_vec0) * 1000.0, 2)

        # 3. Evidence-Aware Ranking & Reciprocal Rank Fusion
        t_rank0 = time.perf_counter()
        candidate_ids = set(lex_rank_map.keys()) | set(sem_rank_map.keys())
        # Always consider direct operational evidence so essential proof is never pruned early
        for cid, chunk in chunk_by_id.items():
            if str(chunk["document_id"]) in allowed_doc_ids and str(
                chunk.get("document_type") or ""
            ) in {"INCIDENT", "PIPELINE_RUN", "QUALITY_RESULT", "LINEAGE", "DATASET_VERSION"}:
                candidate_ids.add(cid)
        if not candidate_ids:
            candidate_ids = {str(c["chunk_id"]) for c in scoped_chunks}

        rrf_k = ret_cfg.rrf_k
        fused: list[tuple[str, float, str]] = []
        for cid in candidate_ids:
            chunk = chunk_by_id[cid]
            doc_id = str(chunk["document_id"])
            doc_type = str(chunk["document_type"])
            meta = dict(chunk.get("metadata") or {})
            ev_item = evidence_by_doc_id.get(doc_id)

            base_rrf = 0.0
            reasons: list[str] = []
            if cid in lex_rank_map:
                base_rrf += 1.0 / (rrf_k + lex_rank_map[cid])
                reasons.append(f"lexical#{lex_rank_map[cid]}")
            if cid in sem_rank_map:
                base_rrf += 1.0 / (rrf_k + sem_rank_map[cid])
                reasons.append(f"semantic#{sem_rank_map[cid]}")

            # Suppress generic docs/configs so they cannot outrank direct operational evidence
            if doc_type in {"APPLICATION_DOCUMENTATION", "PIPELINE_CONFIGURATION"}:
                base_rrf *= ret_cfg.doc_penalty_multiplier

            score = base_rrf
            type_weight = float(ret_cfg.evidence_type_weights.get(doc_type, 0.005))
            score += type_weight
            if type_weight >= 0.02:
                reasons.append(f"type_priority({doc_type})")

            chunk_inc = str(chunk.get("incident_id") or meta.get("incident_id") or "")
            if incident_id and chunk_inc == incident_id:
                score += ret_cfg.exact_incident_boost
                reasons.append("exact_incident")

            chunk_run = str(meta.get("run_id") or "")
            if target_run_id and chunk_run == target_run_id:
                score += ret_cfg.exact_run_boost
                reasons.append("exact_run")

            chunk_pipe = str(chunk.get("pipeline_name") or meta.get("pipeline_name") or "")
            if pipeline_name and chunk_pipe == pipeline_name:
                score += ret_cfg.pipeline_match_boost
                reasons.append("pipeline_match")

            chunk_datasets = {str(d) for d in (meta.get("dataset_ids") or [])}
            if inferred_datasets and (
                (chunk_datasets & inferred_datasets)
                or any(
                    ds in str(chunk.get("source_reference") or "")
                    for ds in inferred_datasets
                )
            ):
                score += ret_cfg.dataset_match_boost
                reasons.append("dataset_match")

            if doc_id in allowed_doc_ids and ev_item is not None and ev_item.priority_tier <= 2:
                score += 0.006
                reasons.append("direct_evidence")

            fused.append((cid, score, ", ".join(reasons) or "scoped_fallback"))

        fused.sort(key=lambda item: (-item[1], item[0]))

        # Deduplicate overlapping chunks + enforce per-evidence-type caps
        hits: list[RetrievalHit] = []
        per_doc_counts: dict[str, int] = {}
        per_type_counts: dict[str, int] = {}
        seen_texts: set[str] = set()
        dropped_by_type_cap = 0
        dropped_duplicates = 0

        for cid, rrf_score, reason in fused:
            chunk = chunk_by_id[cid]
            doc_id = str(chunk["document_id"])
            doc_type = str(chunk["document_type"])
            type_cap = int(ret_cfg.max_docs_per_evidence_type.get(doc_type, 2))
            if per_type_counts.get(doc_type, 0) >= type_cap:
                dropped_by_type_cap += 1
                continue
            if per_doc_counts.get(doc_id, 0) >= 1:
                dropped_duplicates += 1
                continue
            text_key = str(chunk["chunk_text"]).strip()
            if text_key in seen_texts:
                dropped_duplicates += 1
                continue

            seen_texts.add(text_key)
            per_doc_counts[doc_id] = per_doc_counts.get(doc_id, 0) + 1
            per_type_counts[doc_type] = per_type_counts.get(doc_type, 0) + 1

            ev_item = evidence_by_doc_id.get(doc_id)
            ev_id = (
                ev_item.evidence_id
                if ev_item is not None
                else str(chunk.get("metadata", {}).get("evidence_id") or f"E_DOC_{doc_id[-4:]}")
            )
            hits.append(
                RetrievalHit(
                    chunk_id=cid,
                    document_id=doc_id,
                    document_type=doc_type,
                    source_reference=str(chunk["source_reference"]),
                    evidence_id=ev_id,
                    chunk_text=text_key,
                    retrieval_rank=len(hits) + 1,
                    lexical_score=lex_score_map.get(cid),
                    semantic_score=sem_score_map.get(cid),
                    rrf_score=round(rrf_score, 6),
                    inclusion_reason=reason,
                    metadata=dict(chunk.get("metadata") or {}),
                )
            )
            if len(hits) >= ret_cfg.final_context_documents:
                break

        ranking_ms = round((time.perf_counter() - t_rank0) * 1000.0, 2)
        metrics = RetrievalMetrics(
            keyword_retrieval_ms=keyword_ms,
            vector_retrieval_ms=vector_ms,
            ranking_ms=ranking_ms,
            scoped_chunks_count=len(scoped_chunks),
            fts_candidates_count=fts_candidates_count,
            vector_candidates_count=vector_candidates_count,
            dropped_by_type_cap=dropped_by_type_cap,
            dropped_duplicates=dropped_duplicates,
        )
        return hits, metrics
