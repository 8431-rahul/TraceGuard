"""Pydantic domain schemas for local AI investigations, evidence, RAG, and evaluation."""

from __future__ import annotations

from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class DocumentType(StrEnum):
    """Supported operational metadata document classes in the RAG store."""

    INCIDENT = "INCIDENT"
    PIPELINE_RUN = "PIPELINE_RUN"
    QUALITY_RESULT = "QUALITY_RESULT"
    ML_ANOMALY = "ML_ANOMALY"
    LINEAGE = "LINEAGE"
    DATASET_VERSION = "DATASET_VERSION"
    HISTORICAL_RESOLUTION = "HISTORICAL_RESOLUTION"
    APPLICATION_DOCUMENTATION = "APPLICATION_DOCUMENTATION"
    PIPELINE_CONFIGURATION = "PIPELINE_CONFIGURATION"
    LOG_EVENT = "LOG_EVENT"


class ConfidenceLevel(StrEnum):
    """Qualitative evidence-support label (never a calibrated probability)."""

    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"


class OllamaStatus(BaseModel):
    """Point-in-time connectivity and local model availability status."""

    available: bool
    base_url: str
    configured_llm_model: str
    configured_embedding_model: str
    installed_models: list[str] = Field(default_factory=list)
    llm_installed: bool = False
    embedding_installed: bool = False
    status_message: str
    manual_install_hint: str | None = None


class EvidenceItem(BaseModel):
    """Normalized operational evidence record with strict traceability ID (``E###``)."""

    evidence_id: str
    evidence_type: DocumentType
    source_table_or_file: str
    source_record_id: str
    pipeline_name: str | None = None
    run_id: str | None = None
    incident_id: str | None = None
    event_timestamp: str | None = None
    execution_provenance: str = "OBSERVED_LOCAL_EXECUTION"
    business_data_provenance: str = "SYNTHETIC_DEMO"
    priority_tier: int = 2
    content: str
    collected_timestamp: str
    metadata: dict[str, Any] = Field(default_factory=dict)


class DocumentChunk(BaseModel):
    """Searchable operational document chunk with binary float32 embedding metadata."""

    chunk_id: str
    document_id: str
    document_type: DocumentType
    source_reference: str
    chunk_text: str
    chunk_sequence: int
    pipeline_name: str | None = None
    incident_id: str | None = None
    evidence_id: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class RetrievalHit(BaseModel):
    """Ranked hybrid retrieval result combining FTS5 lexical + cosine semantic scores."""

    chunk_id: str
    document_id: str
    document_type: str
    source_reference: str
    evidence_id: str
    chunk_text: str
    retrieval_rank: int
    lexical_score: float | None = None
    semantic_score: float | None = None
    rrf_score: float = 0.0
    inclusion_reason: str = ""
    metadata: dict[str, Any] = Field(default_factory=dict)


class ConfirmedFact(BaseModel):
    """Fact explicitly supported by retrieved evidence IDs."""

    claim: str
    evidence_ids: list[str] = Field(default_factory=list)


class RootCauseHypothesis(BaseModel):
    """Candidate root cause explanation linked to supporting/missing evidence."""

    hypothesis: str
    confidence: ConfidenceLevel = ConfidenceLevel.LOW
    supporting_evidence: list[str] = Field(default_factory=list)
    contradicting_evidence: list[str] = Field(default_factory=list)
    missing_evidence: list[str] = Field(default_factory=list)


class ContributingFactor(BaseModel):
    """Related condition that may have contributed to the failure."""

    factor: str
    evidence_ids: list[str] = Field(default_factory=list)


class DownstreamImpactFinding(BaseModel):
    """Impact observation matching Phase 3/3.1 lineage impact classifications."""

    asset_id: str
    impact_classification: str
    operational_status: str = "NONE"
    details: str
    evidence_ids: list[str] = Field(default_factory=list)


class RecommendedCheck(BaseModel):
    """Read-only verification check suggested for a human engineer."""

    action: str
    rationale: str
    evidence_ids: list[str] = Field(default_factory=list)


class InvestigationReport(BaseModel):
    """Strict Pydantic schema enforced on LLM root-cause investigation responses."""

    incident_id: str
    investigation_summary: str
    investigation_status: str = "COMPLETED"
    confirmed_facts: list[ConfirmedFact] = Field(default_factory=list)
    root_cause_hypotheses: list[RootCauseHypothesis] = Field(default_factory=list)
    contributing_factors: list[ContributingFactor] = Field(default_factory=list)
    downstream_impact: list[DownstreamImpactFinding] = Field(default_factory=list)
    recommended_checks: list[RecommendedCheck] = Field(default_factory=list)
    unknowns: list[str] = Field(default_factory=list)
    evidence_references: list[str] = Field(default_factory=list)


class VerificationResult(BaseModel):
    """Post-generation verification checks and sanitized report."""

    validation_status: str  # PASSED | PASSED_WITH_WARNINGS | FAILED
    warnings: list[str] = Field(default_factory=list)
    removed_claims_count: int = 0
    invalid_evidence_ids: list[str] = Field(default_factory=list)
    sanitized_report: InvestigationReport


class RetrievalMetrics(BaseModel):
    """Per-stage retrieval timing and candidate diagnostics."""

    keyword_retrieval_ms: float = 0.0
    vector_retrieval_ms: float = 0.0
    ranking_ms: float = 0.0
    scoped_chunks_count: int = 0
    fts_candidates_count: int = 0
    vector_candidates_count: int = 0
    dropped_by_type_cap: int = 0
    dropped_duplicates: int = 0


class ContextSelectionDecision(BaseModel):
    """Explains why an evidence chunk was included or excluded from the prompt."""

    evidence_id: str
    document_type: str
    decision: str  # INCLUDED | DROPPED
    reason: str
    char_count: int = 0
    rrf_score: float = 0.0


class ContextStats(BaseModel):
    """Measured prompt construction utilization and selection breakdown."""

    prompt_chars: int = 0
    prompt_char_budget: int = 0
    prompt_token_estimate: int = 0
    max_context_tokens: int = 8192
    budget_utilization_pct: float = 0.0
    selected_chunks: int = 0
    dropped_chunks: int = 0
    selection_by_type: dict[str, int] = Field(default_factory=dict)
    decisions: list[ContextSelectionDecision] = Field(default_factory=list)


class InvestigationPerformanceMetrics(BaseModel):
    """End-to-end 10-stage CPU & RAG latency breakdown persisted per investigation."""

    investigation_id: str = ""
    evidence_collection_ms: float = 0.0
    document_processing_ms: float = 0.0
    embedding_generation_ms: float = 0.0
    keyword_retrieval_ms: float = 0.0
    vector_retrieval_ms: float = 0.0
    ranking_ms: float = 0.0
    context_construction_ms: float = 0.0
    llm_generation_ms: float = 0.0
    response_validation_ms: float = 0.0
    total_investigation_ms: float = 0.0
    prompt_token_estimate: int = 0
    prompt_tokens_actual: int | None = None
    generated_token_count: int | None = None
    llm_load_ms: float | None = None
    prompt_eval_ms: float | None = None
    token_eval_ms: float | None = None
    tokens_per_second: float | None = None
    retrieved_documents_count: int = 0
    selected_chunks_count: int = 0
    dropped_chunks_count: int = 0
    embedding_cache_hits: int = 0
    embedding_cache_misses: int = 0
    context_utilization_pct: float = 0.0
    bottleneck_stage: str = "UNKNOWN"
    selection_breakdown: dict[str, Any] = Field(default_factory=dict)
    model_name: str = ""


class InvestigationOutcome(BaseModel):
    """End-to-end result persisted and returned to CLI and Streamlit."""

    investigation_id: str
    incident_id: str
    user_question: str
    investigation_status: str
    model_name: str
    embedding_model_name: str
    execution_duration: float
    created_timestamp: str
    source_provenance: str
    report: InvestigationReport | None = None
    verification: VerificationResult | None = None
    retrieved_hits: list[RetrievalHit] = Field(default_factory=list)
    collected_evidence: list[EvidenceItem] = Field(default_factory=list)
    performance: InvestigationPerformanceMetrics | None = None
    context_stats: ContextStats | None = None
    error_message: str | None = None
    raw_response: str | None = None
