"""Document normalization, token-bounded chunking, and incremental SHA-256 indexing."""

from __future__ import annotations

import hashlib
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

from traceguard.ai.models import DocumentChunk, EvidenceItem
from traceguard.ai.ollama_client import OllamaClient
from traceguard.config.loader import TraceGuardConfig
from traceguard.metadata.ai_repository import AIMetadataRepository


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _content_sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def build_document_id(item: EvidenceItem) -> str:
    """Create a stable canonical document identifier for incremental RAG indexing."""
    key = str(
        item.metadata.get("doc_key")
        or f"{item.evidence_type.value}:{item.source_table_or_file}:{item.source_record_id}"
    )
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]
    return f"doc-{digest}"


def _group_atomic_blocks(lines: list[str]) -> list[str]:
    """Group multi-line diagnostic entries (errors, quality checks, lineage) atomically."""
    blocks: list[str] = []
    cur: list[str] = []
    for line in lines:
        stripped = line.strip()
        # Start a new logical block at section headings or bullet records, preserving single-line KV
        if cur and (
            stripped.startswith(("- check=", "- asset=", "- version="))
            or stripped.startswith(
                ("Recorded Evidence Payload:", "Execution Metadata:", "Recorded Downstream Impact")
            )
        ):
            blocks.append("\n".join(cur))
            cur = [line]
        else:
            cur.append(line)
            if not stripped:
                blocks.append("\n".join(cur))
                cur = []
    if cur:
        blocks.append("\n".join(cur))
    return [b for b in blocks if b.strip()]


def chunk_evidence_item(
    item: EvidenceItem,
    document_id: str,
    *,
    target_tokens: int = 500,
    overlap_tokens: int = 70,
    chars_per_token: int = 4,
    per_type_target_tokens: dict[str, int] | None = None,
    deduplicate: bool = True,
) -> list[DocumentChunk]:
    """Split operational text with evidence-type-specific budgets, preserving relationships."""
    effective_tokens = target_tokens
    if per_type_target_tokens and item.evidence_type.value in per_type_target_tokens:
        effective_tokens = per_type_target_tokens[item.evidence_type.value]
    max_chars = max(effective_tokens * chars_per_token, 400)
    overlap_chars = min(overlap_tokens * chars_per_token, max_chars // 2)
    header = (
        f"Type={item.evidence_type.value} "
        f"Source={item.source_table_or_file} Record={item.source_record_id} "
        f"Pipeline={item.pipeline_name or '-'} Run={item.run_id or '-'} "
        f"Provenance={item.execution_provenance}/{item.business_data_provenance}\n"
    )
    body = item.content.strip()
    if not body:
        return []

    base_meta = {
        "evidence_id": item.evidence_id,
        "source_table_or_file": item.source_table_or_file,
        "source_record_id": item.source_record_id,
        "pipeline_name": item.pipeline_name,
        "run_id": item.run_id,
        "incident_id": item.incident_id,
        "event_timestamp": item.event_timestamp,
        "priority_tier": item.priority_tier,
        "execution_provenance": item.execution_provenance,
        "business_data_provenance": item.business_data_provenance,
        **item.metadata,
    }

    if len(header) + len(body) <= max_chars:
        return [
            DocumentChunk(
                chunk_id=f"chk-{document_id}-000",
                document_id=document_id,
                document_type=item.evidence_type,
                source_reference=f"{item.source_table_or_file}:{item.source_record_id}",
                chunk_text=header + body,
                chunk_sequence=0,
                pipeline_name=item.pipeline_name,
                incident_id=item.incident_id,
                evidence_id=item.evidence_id,
                metadata=base_meta,
            )
        ]

    # Preserve operational atomic groups where possible instead of tearing key-value blocks apart
    lines = body.splitlines()
    if item.evidence_type.value in {
        "INCIDENT",
        "PIPELINE_RUN",
        "QUALITY_RESULT",
        "LINEAGE",
        "DATASET_VERSION",
    }:
        atomic_units = _group_atomic_blocks(lines)
    else:
        atomic_units = lines

    raw_segments: list[str] = []
    cur_units: list[str] = []
    cur_len = len(header)

    for unit in atomic_units:
        unit_len = len(unit) + 1
        if cur_units and cur_len + unit_len > max_chars:
            raw_segments.append("\n".join(cur_units))
            overlap: list[str] = []
            ov_len = 0
            for prev_unit in reversed(cur_units):
                if ov_len + len(prev_unit) + 1 > overlap_chars:
                    break
                overlap.insert(0, prev_unit)
                ov_len += len(prev_unit) + 1
            cur_units = [*overlap, unit]
            cur_len = len(header) + ov_len + unit_len
        else:
            cur_units.append(unit)
            cur_len += unit_len

    if cur_units:
        raw_segments.append("\n".join(cur_units))

    seen_seg_hashes: set[str] = set()
    chunks: list[DocumentChunk] = []
    for seg in raw_segments:
        normalized = seg.strip()
        if not normalized:
            continue
        if deduplicate:
            seg_h = _content_sha256(normalized)
            if seg_h in seen_seg_hashes:
                continue
            seen_seg_hashes.add(seg_h)
        idx = len(chunks)
        chunks.append(
            DocumentChunk(
                chunk_id=f"chk-{document_id}-{idx:03d}",
                document_id=document_id,
                document_type=item.evidence_type,
                source_reference=f"{item.source_table_or_file}:{item.source_record_id}",
                chunk_text=f"{header}{normalized}",
                chunk_sequence=idx,
                pipeline_name=item.pipeline_name,
                incident_id=item.incident_id,
                evidence_id=item.evidence_id,
                metadata=dict(base_meta),
            )
        )
    return chunks


@dataclass(frozen=True)
class IndexingSummary:
    """Audit summary of an incremental or full RAG indexing pass."""

    operation_id: str
    operation_type: str
    documents_scanned: int
    documents_indexed: int
    documents_skipped: int
    documents_superseded: int
    chunks_written: int
    embedding_model: str
    fts5_enabled: bool
    document_processing_ms: float = 0.0
    embedding_generation_ms: float = 0.0


class DocumentProcessor:
    """Normalizes, chunks, embeds, and incrementally indexes operational evidence."""

    def __init__(
        self,
        config: TraceGuardConfig,
        repo: AIMetadataRepository,
        ollama: OllamaClient,
    ) -> None:
        self.config = config
        self.repo = repo
        self.ollama = ollama

    def index_items(
        self,
        items: list[EvidenceItem],
        *,
        force_reindex: bool = False,
        mark_missing_superseded: bool = False,
        operation_type: str = "INCREMENTAL_INDEX",
    ) -> IndexingSummary:
        """Index new or modified operational documents; skip unchanged documents."""
        now_iso = _utc_now()
        emb_model = self.config.ai_config.ollama.embedding_model
        chunk_cfg = self.config.ai_config.chunking

        if force_reindex:
            self.repo.clear_index()
            operation_type = "FULL_REINDEX"

        scanned = len(items)
        indexed = 0
        skipped = 0
        superseded = 0
        chunks_written = 0
        active_doc_ids: set[str] = set()

        to_embed: list[tuple[EvidenceItem, str, str, list[DocumentChunk]]] = []
        t_proc0 = time.perf_counter()
        for item in items:
            doc_id = build_document_id(item)
            active_doc_ids.add(doc_id)
            chunks = chunk_evidence_item(
                item,
                doc_id,
                target_tokens=chunk_cfg.target_tokens,
                overlap_tokens=chunk_cfg.overlap_tokens,
                chars_per_token=chunk_cfg.chars_per_token_estimate,
                per_type_target_tokens=chunk_cfg.per_type_target_tokens,
                deduplicate=chunk_cfg.deduplicate_chunks,
            )
            if not chunks:
                continue
            combined_hash = _content_sha256(
                "\n".join(c.chunk_text for c in chunks) + f"|{emb_model}"
            )

            existing = self.repo.get_document(doc_id)
            if (
                not force_reindex
                and existing is not None
                and existing["indexing_status"] == "INDEXED"
                and existing["content_hash"] == combined_hash
                and self.repo.count_chunks_for_document(doc_id, emb_model) == len(chunks)
            ):
                skipped += 1
                continue
            to_embed.append((item, doc_id, combined_hash, chunks))
        doc_proc_ms = round((time.perf_counter() - t_proc0) * 1000.0, 2)

        emb_ms = 0.0
        if to_embed:
            t_emb0 = time.perf_counter()
            self.ollama.ensure_model_installed(emb_model)
            all_texts: list[str] = []
            offsets: list[tuple[int, int]] = []
            for _, _, _, chunks in to_embed:
                start = len(all_texts)
                all_texts.extend(c.chunk_text for c in chunks)
                offsets.append((start, len(all_texts)))

            # Batch embedding requests conservatively for laptop memory
            batch_size = 16
            all_vectors: list[list[float]] = []
            for i in range(0, len(all_texts), batch_size):
                batch_vecs = self.ollama.embed_texts(
                    all_texts[i : i + batch_size],
                    model=emb_model,
                    verify_model=False,
                )
                all_vectors.extend(batch_vecs)
            emb_ms = round((time.perf_counter() - t_emb0) * 1000.0, 2)

            for (item, doc_id, combined_hash, chunks), (s_idx, e_idx) in zip(
                to_embed, offsets, strict=True
            ):
                vecs = all_vectors[s_idx:e_idx]
                written = self.repo.upsert_document_with_chunks(
                    document_id=doc_id,
                    document_type=item.evidence_type.value,
                    source_reference=f"{item.source_table_or_file}:{item.source_record_id}",
                    content_hash=combined_hash,
                    pipeline_name=item.pipeline_name,
                    incident_id=item.incident_id,
                    chunks=chunks,
                    embeddings=vecs,
                    embedding_model=emb_model,
                    now_iso=now_iso,
                )
                indexed += 1
                chunks_written += written

        if mark_missing_superseded:
            for existing_doc in self.repo.list_documents(status="INDEXED"):
                if existing_doc["document_id"] not in active_doc_ids:
                    self.repo.mark_document_superseded(str(existing_doc["document_id"]), now_iso)
                    superseded += 1

        op_id = f"idx-{uuid.uuid4().hex[:10]}"
        self.repo.record_index_operation(
            operation_id=op_id,
            operation_type=operation_type,
            documents_scanned=scanned,
            documents_indexed=indexed,
            documents_skipped=skipped,
            documents_superseded=superseded,
            chunks_written=chunks_written,
            embedding_model=emb_model,
            status="SUCCESS",
            notes=None,
            now_iso=now_iso,
        )
        return IndexingSummary(
            operation_id=op_id,
            operation_type=operation_type,
            documents_scanned=scanned,
            documents_indexed=indexed,
            documents_skipped=skipped,
            documents_superseded=superseded,
            chunks_written=chunks_written,
            embedding_model=emb_model,
            fts5_enabled=self.repo.fts5_enabled,
            document_processing_ms=doc_proc_ms,
            embedding_generation_ms=emb_ms,
        )
