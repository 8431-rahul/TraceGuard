"""Parameterized SQLite repository for Phase 4 RAG index and AI investigation history."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import numpy as np

from traceguard.ai.models import DocumentChunk, InvestigationPerformanceMetrics, RetrievalHit
from traceguard.metadata.database import (
    check_fts5_available,
    initialize_database,
    sqlite_connection,
)


def encode_embedding(vector: list[float] | np.ndarray) -> bytes:
    """Serialize an embedding vector cleanly as compact IEEE-754 float32 binary bytes."""
    arr = np.asarray(vector, dtype=np.float32).ravel()
    return arr.tobytes()


def decode_embedding(blob: bytes | None) -> np.ndarray:
    """Deserialize float32 binary bytes back into a 1D NumPy array."""
    if not blob:
        return np.zeros(0, dtype=np.float32)
    return np.frombuffer(blob, dtype=np.float32)


class AIMetadataRepository:
    """SQLite persistence for RAG documents, binary embeddings, FTS5, & AI investigations."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        initialize_database(self.db_path)
        self._fts5_supported = self._probe_fts5()

    def _probe_fts5(self) -> bool:
        with sqlite_connection(self.db_path) as conn:
            return check_fts5_available(conn)

    @property
    def fts5_enabled(self) -> bool:
        return self._fts5_supported

    # ------------------------------------------------------------------
    # RAG DOCUMENTS & CHUNKS
    # ------------------------------------------------------------------
    def get_document(self, document_id: str) -> dict[str, Any] | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT * FROM rag_documents WHERE document_id = ?",
                (document_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    def list_documents(self, *, status: str | None = None) -> list[dict[str, Any]]:
        if status:
            sql = (
                "SELECT * FROM rag_documents WHERE indexing_status = ? "
                "ORDER BY updated_timestamp DESC"
            )
            params: tuple[Any, ...] = (status,)
        else:
            sql = "SELECT * FROM rag_documents ORDER BY updated_timestamp DESC"
            params = ()
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    def count_chunks_for_document(self, document_id: str, embedding_model: str) -> int:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS cnt FROM rag_chunks
                WHERE document_id = ? AND embedding_model = ? AND embedding_vector IS NOT NULL
                """,
                (document_id, embedding_model),
            ).fetchone()
        return int(row["cnt"] or 0)

    def upsert_document_with_chunks(
        self,
        *,
        document_id: str,
        document_type: str,
        source_reference: str,
        content_hash: str,
        pipeline_name: str | None,
        incident_id: str | None,
        chunks: list[DocumentChunk],
        embeddings: list[list[float]],
        embedding_model: str,
        now_iso: str,
    ) -> int:
        """Persist document metadata, compact float32 chunk blobs, and FTS5 entries."""
        if len(chunks) != len(embeddings):
            raise ValueError("chunks and embeddings lengths must match.")

        with sqlite_connection(self.db_path) as conn:
            existing = conn.execute(
                "SELECT created_timestamp FROM rag_documents WHERE document_id = ?",
                (document_id,),
            ).fetchone()
            created_ts = existing["created_timestamp"] if existing is not None else now_iso

            conn.execute(
                """
                INSERT INTO rag_documents (
                    document_id, document_type, source_reference, content_hash,
                    pipeline_name, incident_id, indexing_status,
                    created_timestamp, updated_timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, 'INDEXED', ?, ?)
                ON CONFLICT(document_id) DO UPDATE SET
                    document_type = excluded.document_type,
                    source_reference = excluded.source_reference,
                    content_hash = excluded.content_hash,
                    pipeline_name = excluded.pipeline_name,
                    incident_id = excluded.incident_id,
                    indexing_status = 'INDEXED',
                    updated_timestamp = excluded.updated_timestamp
                """,
                (
                    document_id,
                    document_type,
                    source_reference,
                    content_hash,
                    pipeline_name,
                    incident_id,
                    created_ts,
                    now_iso,
                ),
            )

            conn.execute("DELETE FROM rag_chunks WHERE document_id = ?", (document_id,))
            if self._fts5_supported:
                conn.execute("DELETE FROM rag_chunks_fts WHERE document_id = ?", (document_id,))

            for chunk, vec in zip(chunks, embeddings, strict=True):
                vec_bytes = encode_embedding(vec)
                dim = len(vec)
                conn.execute(
                    """
                    INSERT INTO rag_chunks (
                        chunk_id, document_id, chunk_text, chunk_sequence,
                        embedding_vector, embedding_model, embedding_dimension, metadata_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        chunk.chunk_id,
                        document_id,
                        chunk.chunk_text,
                        chunk.chunk_sequence,
                        vec_bytes,
                        embedding_model,
                        dim,
                        json.dumps(chunk.metadata),
                    ),
                )
                if self._fts5_supported:
                    conn.execute(
                        """
                        INSERT INTO rag_chunks_fts (
                            chunk_id, document_id, document_type,
                            pipeline_name, incident_id, chunk_text
                        )
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            chunk.chunk_id,
                            document_id,
                            document_type,
                            pipeline_name or "",
                            incident_id or "",
                            chunk.chunk_text,
                        ),
                    )
        return len(chunks)

    def mark_document_superseded(self, document_id: str, now_iso: str) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                UPDATE rag_documents
                SET indexing_status = 'SUPERSEDED', updated_timestamp = ?
                WHERE document_id = ?
                """,
                (now_iso, document_id),
            )
            conn.execute("DELETE FROM rag_chunks WHERE document_id = ?", (document_id,))
            if self._fts5_supported:
                conn.execute("DELETE FROM rag_chunks_fts WHERE document_id = ?", (document_id,))

    def clear_index(self) -> None:
        """Clear indexed chunks and documents cleanly prior to full ``reindex``."""
        with sqlite_connection(self.db_path) as conn:
            conn.execute("DELETE FROM rag_chunks")
            conn.execute("DELETE FROM rag_documents")
            if self._fts5_supported:
                conn.execute("DELETE FROM rag_chunks_fts")

    def record_index_operation(
        self,
        *,
        operation_id: str,
        operation_type: str,
        documents_scanned: int,
        documents_indexed: int,
        documents_skipped: int,
        documents_superseded: int,
        chunks_written: int,
        embedding_model: str,
        status: str,
        notes: str | None,
        now_iso: str,
    ) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO rag_index_history (
                    operation_id, operation_type, documents_scanned, documents_indexed,
                    documents_skipped, documents_superseded, chunks_written,
                    embedding_model, fts5_enabled, status, notes, created_timestamp
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    operation_id,
                    operation_type,
                    documents_scanned,
                    documents_indexed,
                    documents_skipped,
                    documents_superseded,
                    chunks_written,
                    embedding_model,
                    1 if self._fts5_supported else 0,
                    status,
                    notes,
                    now_iso,
                ),
            )

    def list_index_history(self, limit: int = 20) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM rag_index_history ORDER BY created_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]

    def get_index_summary(self) -> dict[str, Any]:
        with sqlite_connection(self.db_path) as conn:
            doc_cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM rag_documents WHERE indexing_status = 'INDEXED'"
                ).fetchone()[0]
            )
            sup_cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM rag_documents WHERE indexing_status = 'SUPERSEDED'"
                ).fetchone()[0]
            )
            chunk_cnt = int(conn.execute("SELECT COUNT(*) FROM rag_chunks").fetchone()[0])
            by_type = {
                str(r["document_type"]): int(r["cnt"])
                for r in conn.execute(
                    """
                    SELECT document_type, COUNT(*) AS cnt
                    FROM rag_documents
                    WHERE indexing_status = 'INDEXED'
                    GROUP BY document_type
                    """
                ).fetchall()
            }
        last_ops = self.list_index_history(limit=1)
        return {
            "indexed_documents": doc_cnt,
            "superseded_documents": sup_cnt,
            "total_chunks": chunk_cnt,
            "fts5_enabled": self._fts5_supported,
            "documents_by_type": by_type,
            "last_index_operation": last_ops[0] if last_ops else None,
        }

    # ------------------------------------------------------------------
    # SEARCH QUERIES (FTS5 + BINARY VECTORS)
    # ------------------------------------------------------------------
    def search_fts5(self, fts_query: str, *, limit: int = 25) -> list[dict[str, Any]]:
        """Query SQLite FTS5 using BM25 score (smaller magnitude is better; negated to +)."""
        if not self._fts5_supported or not fts_query.strip():
            return []
        sql = """
            SELECT
                c.chunk_id, c.document_id, c.chunk_text, c.metadata_json,
                d.document_type, d.source_reference, d.pipeline_name, d.incident_id,
                (-bm25(rag_chunks_fts)) AS lexical_score
            FROM rag_chunks_fts
            JOIN rag_chunks AS c ON c.chunk_id = rag_chunks_fts.chunk_id
            JOIN rag_documents AS d ON d.document_id = c.document_id
            WHERE rag_chunks_fts MATCH ?
              AND d.indexing_status = 'INDEXED'
            ORDER BY bm25(rag_chunks_fts) ASC
            LIMIT ?
        """
        try:
            with sqlite_connection(self.db_path) as conn:
                rows = conn.execute(sql, (fts_query, limit)).fetchall()
        except sqlite3.OperationalError:
            return []
        results: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["metadata"] = json.loads(item["metadata_json"] or "{}")
            results.append(item)
        return results

    def list_indexed_chunks_with_embeddings(
        self,
        *,
        embedding_model: str | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch active indexed chunks and compact binary vectors for similarity ranking."""
        sql = """
            SELECT
                c.chunk_id, c.document_id, c.chunk_text, c.chunk_sequence,
                c.embedding_vector, c.embedding_model, c.embedding_dimension, c.metadata_json,
                d.document_type, d.source_reference, d.pipeline_name, d.incident_id
            FROM rag_chunks AS c
            JOIN rag_documents AS d ON d.document_id = c.document_id
            WHERE d.indexing_status = 'INDEXED'
        """
        params: list[Any] = []
        if embedding_model:
            sql += " AND c.embedding_model = ?"
            params.append(embedding_model)

        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()

        results: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["metadata"] = json.loads(item["metadata_json"] or "{}")
            results.append(item)
        return results

    # ------------------------------------------------------------------
    # INVESTIGATION AUDIT HISTORY
    # ------------------------------------------------------------------
    def save_investigation(
        self,
        *,
        investigation_id: str,
        incident_id: str,
        user_question: str,
        model_name: str,
        embedding_model_name: str,
        investigation_status: str,
        created_timestamp: str,
        execution_duration: float,
        source_provenance: str,
        error_message: str | None,
        retrieved_hits: list[RetrievalHit],
        response_id: str | None = None,
        structured_response_json: str | None = None,
        raw_response_reference: str | None = None,
        validation_status: str = "PASSED",
        verification_warnings: list[str] | None = None,
        performance_metrics: InvestigationPerformanceMetrics | None = None,
    ) -> None:
        """Persist investigation header, retrieved evidence trace, and verified report."""
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO ai_investigations (
                    investigation_id, incident_id, user_question, model_name,
                    embedding_model_name, investigation_status, created_timestamp,
                    execution_duration, source_provenance, error_message
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    investigation_id,
                    incident_id,
                    user_question,
                    model_name,
                    embedding_model_name,
                    investigation_status,
                    created_timestamp,
                    execution_duration,
                    source_provenance,
                    error_message,
                ),
            )
            for hit in retrieved_hits:
                conn.execute(
                    """
                    INSERT INTO ai_investigation_evidence (
                        investigation_id, evidence_id, evidence_type, source_reference,
                        retrieval_rank, lexical_score, semantic_score, rrf_score,
                        inclusion_reason, content_snippet
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        investigation_id,
                        hit.evidence_id,
                        hit.document_type,
                        hit.source_reference,
                        hit.retrieval_rank,
                        hit.lexical_score,
                        hit.semantic_score,
                        hit.rrf_score,
                        hit.inclusion_reason,
                        hit.chunk_text[:800],
                    ),
                )
            if response_id is not None:
                conn.execute(
                    """
                    INSERT INTO ai_investigation_responses (
                        response_id, investigation_id, structured_response_json,
                        raw_response_reference, validation_status,
                        verification_warnings_json, created_timestamp
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        response_id,
                        investigation_id,
                        structured_response_json,
                        raw_response_reference,
                        validation_status,
                        json.dumps(verification_warnings or []),
                        created_timestamp,
                    ),
                )
            if performance_metrics is not None:
                self._insert_performance_metrics_conn(
                    conn,
                    investigation_id=investigation_id,
                    metrics=performance_metrics,
                    created_timestamp=created_timestamp,
                )

    def _insert_performance_metrics_conn(
        self,
        conn: sqlite3.Connection,
        *,
        investigation_id: str,
        metrics: InvestigationPerformanceMetrics,
        created_timestamp: str,
    ) -> None:
        conn.execute(
            """
            INSERT INTO ai_investigation_metrics (
                investigation_id, evidence_collection_ms, document_processing_ms,
                embedding_generation_ms, keyword_retrieval_ms, vector_retrieval_ms,
                ranking_ms, context_construction_ms, llm_generation_ms,
                response_validation_ms, total_investigation_ms,
                prompt_token_estimate, prompt_tokens_actual, generated_token_count,
                llm_load_ms, prompt_eval_ms, token_eval_ms, tokens_per_second,
                retrieved_documents_count, selected_chunks_count, dropped_chunks_count,
                embedding_cache_hits, embedding_cache_misses,
                context_utilization_pct, bottleneck_stage, selection_breakdown_json,
                model_name, created_timestamp
            )
            VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            ON CONFLICT(investigation_id) DO UPDATE SET
                evidence_collection_ms = excluded.evidence_collection_ms,
                document_processing_ms = excluded.document_processing_ms,
                embedding_generation_ms = excluded.embedding_generation_ms,
                keyword_retrieval_ms = excluded.keyword_retrieval_ms,
                vector_retrieval_ms = excluded.vector_retrieval_ms,
                ranking_ms = excluded.ranking_ms,
                context_construction_ms = excluded.context_construction_ms,
                llm_generation_ms = excluded.llm_generation_ms,
                response_validation_ms = excluded.response_validation_ms,
                total_investigation_ms = excluded.total_investigation_ms,
                prompt_token_estimate = excluded.prompt_token_estimate,
                prompt_tokens_actual = excluded.prompt_tokens_actual,
                generated_token_count = excluded.generated_token_count,
                llm_load_ms = excluded.llm_load_ms,
                prompt_eval_ms = excluded.prompt_eval_ms,
                token_eval_ms = excluded.token_eval_ms,
                tokens_per_second = excluded.tokens_per_second,
                retrieved_documents_count = excluded.retrieved_documents_count,
                selected_chunks_count = excluded.selected_chunks_count,
                dropped_chunks_count = excluded.dropped_chunks_count,
                embedding_cache_hits = excluded.embedding_cache_hits,
                embedding_cache_misses = excluded.embedding_cache_misses,
                context_utilization_pct = excluded.context_utilization_pct,
                bottleneck_stage = excluded.bottleneck_stage,
                selection_breakdown_json = excluded.selection_breakdown_json,
                model_name = excluded.model_name
            """,
            (
                investigation_id,
                metrics.evidence_collection_ms,
                metrics.document_processing_ms,
                metrics.embedding_generation_ms,
                metrics.keyword_retrieval_ms,
                metrics.vector_retrieval_ms,
                metrics.ranking_ms,
                metrics.context_construction_ms,
                metrics.llm_generation_ms,
                metrics.response_validation_ms,
                metrics.total_investigation_ms,
                metrics.prompt_token_estimate,
                metrics.prompt_tokens_actual,
                metrics.generated_token_count,
                metrics.llm_load_ms,
                metrics.prompt_eval_ms,
                metrics.token_eval_ms,
                metrics.tokens_per_second,
                metrics.retrieved_documents_count,
                metrics.selected_chunks_count,
                metrics.dropped_chunks_count,
                metrics.embedding_cache_hits,
                metrics.embedding_cache_misses,
                metrics.context_utilization_pct,
                metrics.bottleneck_stage,
                json.dumps(metrics.selection_breakdown),
                metrics.model_name,
                created_timestamp,
            ),
        )

    def save_performance_metrics(
        self,
        investigation_id: str,
        metrics: InvestigationPerformanceMetrics,
        created_timestamp: str,
    ) -> None:
        with sqlite_connection(self.db_path) as conn:
            self._insert_performance_metrics_conn(
                conn,
                investigation_id=investigation_id,
                metrics=metrics,
                created_timestamp=created_timestamp,
            )

    def list_performance_metrics(self, *, limit: int = 100) -> list[dict[str, Any]]:
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM ai_investigation_metrics ORDER BY created_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        results: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["selection_breakdown"] = json.loads(
                item.get("selection_breakdown_json") or "{}"
            )
            results.append(item)
        return results

    def save_evaluation_run(
        self,
        *,
        evaluation_id: str,
        mode: str,
        model_name: str,
        embedding_model_name: str,
        scenario_count: int,
        avg_recall_at_k: float,
        avg_precision_at_k: float,
        incident_filtering_accuracy: float,
        schema_validity_rate: float,
        avg_citation_validity_rate: float,
        avg_evidence_coverage: float,
        avg_unsupported_claim_rate: float,
        avg_hypothesis_support_rate: float,
        impact_consistency_rate: float,
        avg_duration_seconds: float,
        scenarios: list[dict[str, Any]],
        evaluated_at: str,
    ) -> None:
        with sqlite_connection(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO rag_evaluation_runs (
                    evaluation_id, mode, model_name, embedding_model_name, scenario_count,
                    avg_recall_at_k, avg_precision_at_k, incident_filtering_accuracy,
                    schema_validity_rate, avg_citation_validity_rate, avg_evidence_coverage,
                    avg_unsupported_claim_rate, avg_hypothesis_support_rate,
                    impact_consistency_rate, avg_duration_seconds, scenarios_json, evaluated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    evaluation_id,
                    mode,
                    model_name,
                    embedding_model_name,
                    scenario_count,
                    avg_recall_at_k,
                    avg_precision_at_k,
                    incident_filtering_accuracy,
                    schema_validity_rate,
                    avg_citation_validity_rate,
                    avg_evidence_coverage,
                    avg_unsupported_claim_rate,
                    avg_hypothesis_support_rate,
                    impact_consistency_rate,
                    avg_duration_seconds,
                    json.dumps(scenarios),
                    evaluated_at,
                ),
            )

    def list_evaluation_runs(
        self,
        *,
        mode: str | None = None,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM rag_evaluation_runs"
        params: list[Any] = []
        if mode:
            sql += " WHERE mode = ?"
            params.append(mode)
        sql += " ORDER BY evaluated_at DESC LIMIT ?"
        params.append(limit)
        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["scenarios"] = json.loads(item.get("scenarios_json") or "[]")
            out.append(item)
        return out

    def list_investigations(
        self,
        *,
        incident_id: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        sql = """
            SELECT
                i.*,
                r.response_id,
                r.structured_response_json,
                r.raw_response_reference,
                r.validation_status,
                r.verification_warnings_json,
                m.llm_generation_ms,
                m.bottleneck_stage,
                m.prompt_token_estimate,
                m.generated_token_count,
                m.tokens_per_second,
                m.context_utilization_pct,
                m.embedding_cache_hits,
                m.embedding_cache_misses,
                m.selected_chunks_count
            FROM ai_investigations AS i
            LEFT JOIN ai_investigation_responses AS r
                ON r.investigation_id = i.investigation_id
            LEFT JOIN ai_investigation_metrics AS m
                ON m.investigation_id = i.investigation_id
        """
        params: list[Any] = []
        if incident_id:
            sql += " WHERE i.incident_id = ?"
            params.append(incident_id)
        sql += " ORDER BY i.created_timestamp DESC LIMIT ?"
        params.append(limit)

        with sqlite_connection(self.db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()

        results: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["structured_response"] = (
                json.loads(item["structured_response_json"])
                if item.get("structured_response_json")
                else None
            )
            item["verification_warnings"] = (
                json.loads(item["verification_warnings_json"])
                if item.get("verification_warnings_json")
                else []
            )
            results.append(item)
        return results

    def get_investigation(self, investigation_id: str) -> dict[str, Any] | None:
        with sqlite_connection(self.db_path) as conn:
            row = conn.execute(
                """
                SELECT
                    i.*,
                    r.response_id,
                    r.structured_response_json,
                    r.raw_response_reference,
                    r.validation_status,
                    r.verification_warnings_json
                FROM ai_investigations AS i
                LEFT JOIN ai_investigation_responses AS r
                    ON r.investigation_id = i.investigation_id
                WHERE i.investigation_id = ?
                """,
                (investigation_id,),
            ).fetchone()
            if row is None:
                return None
            ev_rows = conn.execute(
                """
                SELECT * FROM ai_investigation_evidence
                WHERE investigation_id = ?
                ORDER BY retrieval_rank ASC
                """,
                (investigation_id,),
            ).fetchall()
            perf_row = conn.execute(
                "SELECT * FROM ai_investigation_metrics WHERE investigation_id = ?",
                (investigation_id,),
            ).fetchone()

        item = dict(row)
        item["structured_response"] = (
            json.loads(item["structured_response_json"])
            if item.get("structured_response_json")
            else None
        )
        item["verification_warnings"] = (
            json.loads(item["verification_warnings_json"])
            if item.get("verification_warnings_json")
            else []
        )
        item["evidence_rows"] = [dict(er) for er in ev_rows]
        if perf_row is not None:
            perf_dict = dict(perf_row)
            perf_dict["selection_breakdown"] = json.loads(
                perf_dict.get("selection_breakdown_json") or "{}"
            )
            item["performance_metrics"] = perf_dict
        else:
            item["performance_metrics"] = None
        return item
