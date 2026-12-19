"""Reproducible Retrieval & Response RAG evaluation harness across 6 incident scenarios."""

from __future__ import annotations

import copy
import hashlib
import json
import logging
import math
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from traceguard.ai.context_builder import RAGContextBuilder
from traceguard.ai.document_processor import DocumentProcessor
from traceguard.ai.evidence_collector import IncidentEvidenceCollector
from traceguard.ai.evidence_verifier import EvidenceVerifier
from traceguard.ai.investigator import IncidentInvestigator
from traceguard.ai.models import DocumentType, EvidenceItem, InvestigationReport
from traceguard.ai.ollama_client import OllamaClient, OllamaServiceError
from traceguard.ai.retriever import HybridRetriever
from traceguard.config.loader import TraceGuardConfig, load_config
from traceguard.config.models import OllamaSettings
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.metadata.ai_repository import AIMetadataRepository
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.repository import IncidentRecord, MetadataRepository, PipelineRunRecord
from traceguard.pipelines.runner import run_all_pipelines


def deterministic_test_embedding(text: str, *, dim: int = 64) -> list[float]:
    """Deterministic unit-normalized hashed bag-of-tokens embedding for offline RAG tests."""
    vec = [0.0] * dim
    tokens = [t.strip(".,:;()[]{}\"'").lower() for t in text.split()]
    for tok in tokens:
        if len(tok) < 2:
            continue
        digest = hashlib.sha256(tok.encode("utf-8")).digest()
        idx = int.from_bytes(digest[:4], "little") % dim
        sign = 1.0 if (digest[4] % 2 == 0) else -1.0
        vec[idx] += sign
    norm = math.sqrt(sum(v * v for v in vec))
    if norm == 0.0:
        vec[0] = 1.0
        return vec
    return [round(v / norm, 6) for v in vec]


class OfflineDeterministicOllamaClient(OllamaClient):
    """Offline mock OllamaClient preserving exact OllamaClient interfaces for unit/eval tests."""

    def __init__(self, settings: OllamaSettings | None = None) -> None:
        super().__init__(settings or OllamaSettings())

    def list_models(self) -> list[str]:
        return [self.settings.llm_model, f"{self.settings.embedding_model}:latest"]

    def embed_texts(
        self,
        texts: list[str],
        *,
        model: str | None = None,
        verify_model: bool = True,
    ) -> list[list[float]]:
        _ = (model, verify_model)
        return [deterministic_test_embedding(t) for t in texts]

    def chat(
        self,
        messages: list[dict[str, str]],
        *,
        model: str | None = None,
        json_schema: dict[str, Any] | None = None,
        verify_model: bool = True,
    ) -> str:
        _ = (model, json_schema, verify_model)
        user_msg = messages[-1]["content"]
        inc_id = "inc-unknown"
        for line in user_msg.splitlines():
            if line.startswith("Target Incident ID:"):
                inc_id = line.split(":", 1)[1].strip()
                break

        ev_ids: list[str] = []
        for line in user_msg.splitlines():
            if line.startswith("<<<EVIDENCE id="):
                eid = line.split("id=", 1)[1].split()[0]
                ev_ids.append(eid)

        if not ev_ids:
            return json.dumps(
                InvestigationReport(
                    incident_id=inc_id,
                    investigation_summary="Insufficient evidence to determine the root cause.",
                    unknowns=["No operational evidence items were present in context."],
                ).model_dump()
            )

        primary = ev_ids[0]
        secondary = ev_ids[1] if len(ev_ids) > 1 else primary
        return json.dumps(
            {
                "incident_id": inc_id,
                "investigation_summary": (
                    f"Incident {inc_id} investigated using retrieved evidence "
                    f"({', '.join(ev_ids[:4])}). Failure details match operational records "
                    "on synthetic demo data."
                ),
                "investigation_status": "COMPLETED",
                "confirmed_facts": [
                    {
                        "claim": f"Operational metadata confirms failure details in {primary}.",
                        "evidence_ids": [primary],
                    }
                ],
                "root_cause_hypotheses": [
                    {
                        "hypothesis": (
                            "Observed incident trigger matches recorded quality/upstream error."
                        ),
                        "confidence": "MEDIUM",
                        "supporting_evidence": [primary, secondary],
                        "contradicting_evidence": [],
                        "missing_evidence": ["External upstream ingestion logs outside TraceGuard"],
                    }
                ],
                "contributing_factors": [
                    {
                        "factor": (
                            "Automated quality gate or dependency check halted downstream step."
                        ),
                        "evidence_ids": [secondary],
                    }
                ],
                "downstream_impact": [],
                "recommended_checks": [
                    {
                        "action": (
                            "Inspect quarantined Parquet records and latest pipeline run logs."
                        ),
                        "rationale": "Read-only verification of invalid/quarantined rows.",
                        "evidence_ids": [primary],
                    }
                ],
                "unknowns": [],
                "evidence_references": ev_ids[:4],
            }
        )


@dataclass(frozen=True)
class ScenarioEvalResult:
    """Per-scenario retrieval & response verification metrics."""

    scenario_name: str
    incident_id: str
    pipeline_name: str
    expected_doc_types: list[str]
    retrieved_doc_types: list[str]
    recall_at_k: float
    precision_at_k: float
    relevant_retrieved: int
    irrelevant_retrieved: int
    incident_filter_correct: bool
    schema_valid: bool
    citation_validity_rate: float
    evidence_coverage: float
    unsupported_claim_rate: float
    hypothesis_support_rate: float
    impact_consistency: bool
    duration_seconds: float = 0.0
    bottleneck_stage: str = "NONE"


@dataclass(frozen=True)
class RAGEvaluationSummary:
    """Aggregate benchmark metrics cleanly separating retrieval vs generation checks."""

    mode: str  # OFFLINE_DETERMINISTIC | LIVE_OLLAMA
    scenario_count: int
    avg_recall_at_k: float
    avg_precision_at_k: float
    incident_filtering_accuracy: float
    schema_validity_rate: float
    avg_citation_validity_rate: float
    avg_evidence_coverage: float
    avg_unsupported_claim_rate: float
    avg_hypothesis_support_rate: float
    impact_consistency_rate: float
    avg_duration_seconds: float = 0.0
    model_name: str = ""
    embedding_model_name: str = ""
    evaluation_id: str = ""
    scenarios: list[ScenarioEvalResult] = field(default_factory=list)


def _setup_eval_workspace(base_root: Path) -> TraceGuardConfig:
    repo_root = Path(__file__).resolve().parents[3]
    cfg_dir = base_root / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    for fname in ("pipelines.yaml", "quality_rules.yaml", "lineage.yaml", "anomaly_detection.yaml"):
        src = repo_root / "config" / fname
        if src.is_file():
            (cfg_dir / fname).write_text(src.read_text(encoding="utf-8"), encoding="utf-8")
    (cfg_dir / "ai.yaml").write_text(
        (repo_root / "config" / "ai.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    cfg = load_config(base_root)
    cfg.storage.ensure_directories()
    cfg.quality_config.datasets["customers"].record_count.warning_min = 40
    cfg.quality_config.datasets["customers"].record_count.fail_min = 30
    cfg.quality_config.datasets["orders"].record_count.warning_min = 180
    cfg.quality_config.datasets["orders"].record_count.fail_min = 150
    cfg.quality_config.datasets["daily_revenue"].record_count.warning_min = 1
    cfg.quality_config.datasets["daily_revenue"].record_count.fail_min = 1
    generate_demo_data(
        cfg.storage.raw_dir, seed=42, days=7, num_customers=50, num_orders=200
    )
    return cfg


def evaluate_rag_suite(
    *,
    use_live_ollama: bool = False,
    project_root: Path | None = None,
    scenario_filter: list[str] | None = None,
    llm_model_override: str | None = None,
    persist_summary: bool = False,
) -> RAGEvaluationSummary:
    """Run reproducible offline or optional live-model RAG retrieval + verification benchmark."""
    if use_live_ollama and scenario_filter is None:
        # Representative 3-scenario live CPU benchmark unless caller requests all 6
        scenario_filter = ["duplicate_burst", "schema_drift", "upstream_dependency_failure"]

    with tempfile.TemporaryDirectory(
        prefix="traceguard_rag_eval_",
        ignore_cleanup_errors=True,
    ) as tmp_str:
        cfg = _setup_eval_workspace(Path(tmp_str))
        if llm_model_override:
            cfg.ai_config.ollama.llm_model = llm_model_override
        meta_repo = MetadataRepository(cfg.storage.metadata_db)
        ai_repo = AIMetadataRepository(cfg.storage.metadata_db)
        lineage_repo = LineageMetadataRepository(cfg.storage.metadata_db)

        client: OllamaClient = (
            OllamaClient(cfg.ai_config.ollama)
            if use_live_ollama
            else OfflineDeterministicOllamaClient(cfg.ai_config.ollama)
        )
        if use_live_ollama:
            client.ensure_model_installed(cfg.ai_config.ollama.llm_model)
            client.ensure_model_installed(cfg.ai_config.ollama.embedding_model)

        # Baseline clean run first so historical runs/versions exist
        run_all_pipelines(config=cfg)

        scenarios: list[tuple[str, str, str, list[str]]] = []

        # 1. Duplicate burst (orders_ingestion)
        run_all_pipelines(config=cfg, fault="duplicate_burst", fault_target="orders_ingestion")
        # 2. Schema drift (orders_ingestion)
        run_all_pipelines(config=cfg, fault="schema_drift", fault_target="orders_ingestion")
        # 3. Null spike (customers_ingestion)
        run_all_pipelines(config=cfg, fault="null_spike", fault_target="customers_ingestion")
        # 4. Volume drop (orders_ingestion)
        run_all_pipelines(config=cfg, fault="volume_drop", fault_target="orders_ingestion")

        # Identify the 4 injected incidents + 1 blocked downstream incident
        all_incidents = meta_repo.list_incidents(limit=100)
        for label, p_name, inc_type, exp_types in [
            (
                "duplicate_burst",
                "orders_ingestion",
                "DUPLICATE_BURST",
                [
                    DocumentType.INCIDENT.value,
                    DocumentType.QUALITY_RESULT.value,
                    DocumentType.LINEAGE.value,
                ],
            ),
            (
                "schema_drift",
                "orders_ingestion",
                "SCHEMA_DRIFT",
                [
                    DocumentType.INCIDENT.value,
                    DocumentType.QUALITY_RESULT.value,
                    DocumentType.PIPELINE_RUN.value,
                ],
            ),
            (
                "null_spike",
                "customers_ingestion",
                "NULL_SPIKE",
                [
                    DocumentType.INCIDENT.value,
                    DocumentType.QUALITY_RESULT.value,
                    DocumentType.PIPELINE_RUN.value,
                ],
            ),
            (
                "volume_drop",
                "orders_ingestion",
                "VOLUME_DROP",
                [
                    DocumentType.INCIDENT.value,
                    DocumentType.QUALITY_RESULT.value,
                    DocumentType.PIPELINE_RUN.value,
                ],
            ),
            (
                "upstream_dependency_failure",
                "daily_revenue_mart",
                "DEPENDENCY_BLOCKED",
                [
                    DocumentType.INCIDENT.value,
                    DocumentType.PIPELINE_RUN.value,
                    DocumentType.LINEAGE.value,
                ],
            ),
        ]:
            match = next(
                (
                    i
                    for i in all_incidents
                    if i["pipeline_name"] == p_name and i["incident_type"] == inc_type
                ),
                None,
            )
            if match is not None:
                scenarios.append((label, str(match["incident_id"]), p_name, exp_types))

        # 6. Incomplete business dataset scenario (synthetic partial-day business incident)
        meta_repo.create_pipeline_run(
            PipelineRunRecord(
                run_id="run-eval-incomplete-biz",
                pipeline_name="daily_revenue_mart",
                execution_status="WARNING",
                start_timestamp="2026-12-10T02:00:00Z",
                end_timestamp="2026-12-10T02:00:01Z",
                execution_duration=0.4,
                records_read=1,
                records_written=1,
                error_message="Partial UTC business day coverage (<18h) excluded from ML baseline.",
                execution_metadata={"partial_day_excluded": True},
            )
        )
        meta_repo.create_incident(
            IncidentRecord(
                incident_id="inc-eval-incomplete",
                pipeline_name="daily_revenue_mart",
                run_id="run-eval-incomplete-biz",
                incident_type="INCOMPLETE_BUSINESS_DATA",
                severity="MEDIUM",
                description="Gold daily_revenue boundary UTC day has only 2h source coverage.",
                observed_at="2026-12-10T02:00:02Z",
                incident_status="OPEN",
            )
        )
        scenarios.append(
            (
                "incomplete_business_dataset",
                "inc-eval-incomplete",
                "daily_revenue_mart",
                [DocumentType.INCIDENT.value, DocumentType.PIPELINE_RUN.value],
            )
        )

        collector = IncidentEvidenceCollector(cfg)
        processor = DocumentProcessor(cfg, ai_repo, client)
        retriever = HybridRetriever(cfg, ai_repo, client)
        ctx_builder = RAGContextBuilder(cfg.ai_config)
        verifier = EvidenceVerifier(lineage_repo)

        # Index workspace items incrementally
        processor.index_items(collector.collect_workspace_documents(), force_reindex=False)
        investigator = (
            IncidentInvestigator(cfg, ollama_client=client) if use_live_ollama else None
        )

        allowed_filter = set(scenario_filter) if scenario_filter else None
        results: list[ScenarioEvalResult] = []
        for s_name, inc_id, p_name, exp_types in scenarios:
            if allowed_filter is not None and s_name not in allowed_filter:
                continue
            t_sc0 = time.perf_counter()
            collected: list[EvidenceItem] = collector.collect_for_incident(inc_id)
            if not use_live_ollama:
                processor.index_items(collected, force_reindex=False)

            query = f"Why did {p_name} fail on {s_name} ({inc_id}) and what is the impact?"
            run_id_target = next(
                (e.run_id for e in collected if e.evidence_type == DocumentType.INCIDENT), None
            )
            hits = retriever.retrieve(
                query,
                incident_id=inc_id,
                run_id=run_id_target,
                pipeline_name=p_name,
                collected_evidence=collected,
            )

            ret_types = [h.document_type for h in hits]
            exp_set = set(exp_types)
            rel_hits = sum(1 for t in ret_types if t in exp_set)
            irrel_hits = len(ret_types) - rel_hits
            recall = len(exp_set & set(ret_types)) / len(exp_set)
            prec = rel_hits / max(len(ret_types), 1)
            wrong_incident = any(
                h.metadata.get("incident_id") and h.metadata.get("incident_id") != inc_id
                for h in hits
            )

            prompt_ctx, final_hits = ctx_builder.build_context(
                incident_id=inc_id,
                user_question=query,
                collected_evidence=collected,
                retrieved_hits=hits,
            )
            schema_valid = True
            cit_rate = 1.0
            cov_rate = 1.0
            unsup_rate = 0.0
            hyp_rate = 1.0
            imp_ok = True
            bottleneck_stage = "NONE"
            try:
                if use_live_ollama and investigator is not None:
                    outcome = investigator.investigate(inc_id, question=query)
                    if outcome.investigation_status != "COMPLETED" or outcome.report is None:
                        raise RuntimeError(outcome.error_message or "Live investigation failed")
                    parsed = outcome.report
                    ver = outcome.verification or verifier.verify(
                        parsed, target_incident_id=inc_id, context_hits=outcome.retrieved_hits
                    )
                    ctx_eval_hits = outcome.retrieved_hits
                    if outcome.performance is not None:
                        bottleneck_stage = outcome.performance.bottleneck_stage
                else:
                    raw_resp = client.chat(
                        [
                            {"role": "system", "content": "Respond in InvestigationReport JSON."},
                            {"role": "user", "content": prompt_ctx},
                        ],
                        json_schema="json",
                        verify_model=False,
                    )
                    parsed = InvestigationReport.model_validate_json(raw_resp)
                    ver = verifier.verify(
                        parsed, target_incident_id=inc_id, context_hits=final_hits
                    )
                    ctx_eval_hits = final_hits
                total_cited = max(len(parsed.evidence_references), 1)
                valid_ids = {h.evidence_id for h in ctx_eval_hits}
                valid_cited = sum(1 for e in parsed.evidence_references if e in valid_ids)
                cit_rate = valid_cited / total_cited
                facts = parsed.confirmed_facts
                cov_rate = (
                    sum(1 for f in facts if f.evidence_ids) / len(facts) if facts else 1.0
                )
                unsup_rate = (
                    ver.removed_claims_count / max(len(facts), 1) if facts else 0.0
                )
                hyps = parsed.root_cause_hypotheses
                hyp_rate = (
                    sum(1 for h in hyps if h.supporting_evidence) / len(hyps) if hyps else 1.0
                )
                imp_ok = not any("Aligned downstream impact" in w for w in ver.warnings)
            except Exception:
                schema_valid = False
                cit_rate = 0.0
                cov_rate = 0.0
                unsup_rate = 1.0
                hyp_rate = 0.0
                imp_ok = False

            sc_dur = round(time.perf_counter() - t_sc0, 3)
            results.append(
                ScenarioEvalResult(
                    scenario_name=s_name,
                    incident_id=inc_id,
                    pipeline_name=p_name,
                    expected_doc_types=exp_types,
                    retrieved_doc_types=ret_types,
                    recall_at_k=round(recall, 3),
                    precision_at_k=round(prec, 3),
                    relevant_retrieved=rel_hits,
                    irrelevant_retrieved=irrel_hits,
                    incident_filter_correct=not wrong_incident,
                    schema_valid=schema_valid,
                    citation_validity_rate=round(cit_rate, 3),
                    evidence_coverage=round(cov_rate, 3),
                    unsupported_claim_rate=round(unsup_rate, 3),
                    hypothesis_support_rate=round(hyp_rate, 3),
                    impact_consistency=imp_ok,
                    duration_seconds=sc_dur,
                    bottleneck_stage=bottleneck_stage,
                )
            )

        # Release FileHandlers opened under tmp_str on Windows cleanly
        tg_logger = logging.getLogger("traceguard")
        tmp_resolved = Path(tmp_str).resolve()
        for handler in list(tg_logger.handlers):
            if isinstance(handler, logging.FileHandler):
                h_path = Path(handler.baseFilename).resolve()
                if tmp_resolved in h_path.parents or h_path == tmp_resolved:
                    handler.close()
                    tg_logger.removeHandler(handler)

        n = max(len(results), 1)
        eval_id = f"eval-{uuid.uuid4().hex[:10]}"
        mode_str = "LIVE_OLLAMA" if use_live_ollama else "OFFLINE_DETERMINISTIC"
        summary = RAGEvaluationSummary(
            mode=mode_str,
            scenario_count=len(results),
            avg_recall_at_k=round(sum(r.recall_at_k for r in results) / n, 3),
            avg_precision_at_k=round(sum(r.precision_at_k for r in results) / n, 3),
            incident_filtering_accuracy=round(
                sum(1.0 for r in results if r.incident_filter_correct) / n, 3
            ),
            schema_validity_rate=round(sum(1.0 for r in results if r.schema_valid) / n, 3),
            avg_citation_validity_rate=round(
                sum(r.citation_validity_rate for r in results) / n, 3
            ),
            avg_evidence_coverage=round(sum(r.evidence_coverage for r in results) / n, 3),
            avg_unsupported_claim_rate=round(
                sum(r.unsupported_claim_rate for r in results) / n, 3
            ),
            avg_hypothesis_support_rate=round(
                sum(r.hypothesis_support_rate for r in results) / n, 3
            ),
            impact_consistency_rate=round(
                sum(1.0 for r in results if r.impact_consistency) / n, 3
            ),
            avg_duration_seconds=round(sum(r.duration_seconds for r in results) / n, 3),
            model_name=cfg.ai_config.ollama.llm_model if use_live_ollama else "offline-mock",
            embedding_model_name=(
                cfg.ai_config.ollama.embedding_model if use_live_ollama else "deterministic-hash-64"
            ),
            evaluation_id=eval_id,
            scenarios=results,
        )

    if persist_summary:
        ws_cfg = load_config(project_root)
        ws_repo = AIMetadataRepository(ws_cfg.storage.metadata_db)
        ws_repo.save_evaluation_run(
            evaluation_id=summary.evaluation_id,
            mode=summary.mode,
            model_name=summary.model_name,
            embedding_model_name=summary.embedding_model_name,
            scenario_count=summary.scenario_count,
            avg_recall_at_k=summary.avg_recall_at_k,
            avg_precision_at_k=summary.avg_precision_at_k,
            incident_filtering_accuracy=summary.incident_filtering_accuracy,
            schema_validity_rate=summary.schema_validity_rate,
            avg_citation_validity_rate=summary.avg_citation_validity_rate,
            avg_evidence_coverage=summary.avg_evidence_coverage,
            avg_unsupported_claim_rate=summary.avg_unsupported_claim_rate,
            avg_hypothesis_support_rate=summary.avg_hypothesis_support_rate,
            impact_consistency_rate=summary.impact_consistency_rate,
            avg_duration_seconds=summary.avg_duration_seconds,
            scenarios=[
                {
                    "scenario_name": s.scenario_name,
                    "incident_id": s.incident_id,
                    "pipeline_name": s.pipeline_name,
                    "recall_at_k": s.recall_at_k,
                    "precision_at_k": s.precision_at_k,
                    "relevant_retrieved": s.relevant_retrieved,
                    "irrelevant_retrieved": s.irrelevant_retrieved,
                    "incident_filter_correct": s.incident_filter_correct,
                    "schema_valid": s.schema_valid,
                    "citation_validity_rate": s.citation_validity_rate,
                    "evidence_coverage": s.evidence_coverage,
                    "unsupported_claim_rate": s.unsupported_claim_rate,
                    "duration_seconds": s.duration_seconds,
                    "bottleneck_stage": s.bottleneck_stage,
                }
                for s in summary.scenarios
            ],
            evaluated_at=datetime.now(UTC).isoformat(),
        )
    return summary


def compare_installed_local_models(
    incident_id: str,
    *,
    models: list[str] | None = None,
    project_root: Path | None = None,
    ollama_client: OllamaClient | None = None,
) -> list[dict[str, Any]]:
    """Benchmark already-installed local Ollama LLM models on a single incident without pulling."""
    cfg = load_config(project_root)
    client = ollama_client or OllamaClient(cfg.ai_config.ollama)
    status = client.check_status()
    if not status.available:
        raise OllamaServiceError(status.status_message)

    candidates = models or list(
        dict.fromkeys(
            [cfg.ai_config.ollama.llm_model, *cfg.ai_config.ollama.candidate_llm_models]
        )
    )
    installed_matches = [
        m
        for m in candidates
        if any(inst == m or inst.split(":", 1)[0] == m for inst in status.installed_models)
    ]
    if not installed_matches:
        raise OllamaServiceError(
            "None of the candidate models are installed locally. Pull manually, e.g. "
            "`ollama pull qwen3:4b`."
        )

    rows: list[dict[str, Any]] = []
    for m_name in installed_matches:
        cfg_copy = copy.deepcopy(cfg)
        cfg_copy.ai_config.ollama.llm_model = m_name
        inv = IncidentInvestigator(cfg_copy, ollama_client=client)
        outcome = inv.investigate(incident_id)
        rows.append(
            {
                "model_name": m_name,
                "investigation_id": outcome.investigation_id,
                "status": outcome.investigation_status,
                "validation_status": (
                    outcome.verification.validation_status if outcome.verification else "FAILED"
                ),
                "duration_seconds": outcome.execution_duration,
                "tokens_per_second": (
                    outcome.performance.tokens_per_second if outcome.performance else None
                ),
                "prompt_token_estimate": (
                    outcome.performance.prompt_token_estimate if outcome.performance else 0
                ),
                "generated_token_count": (
                    outcome.performance.generated_token_count if outcome.performance else None
                ),
                "bottleneck_stage": (
                    outcome.performance.bottleneck_stage if outcome.performance else "UNKNOWN"
                ),
            }
        )
    return rows
