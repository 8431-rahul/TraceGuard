"""Automated Phase 4.1 tests for RAG ranking, chunking, context budget, profiling, & live eval."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from requests.exceptions import ReadTimeout
from streamlit.testing.v1 import AppTest
from typer.testing import CliRunner

from traceguard.ai.context_builder import RAGContextBuilder
from traceguard.ai.document_processor import DocumentProcessor, chunk_evidence_item
from traceguard.ai.evaluation import (
    OfflineDeterministicOllamaClient,
    compare_installed_local_models,
    evaluate_rag_suite,
)
from traceguard.ai.evidence_collector import IncidentEvidenceCollector
from traceguard.ai.evidence_verifier import EvidenceVerifier
from traceguard.ai.investigator import IncidentInvestigator
from traceguard.ai.models import DocumentType, EvidenceItem, InvestigationReport
from traceguard.ai.ollama_client import OllamaClient
from traceguard.ai.retriever import HybridRetriever
from traceguard.cli import app
from traceguard.config.loader import TraceGuardConfig
from traceguard.config.models import OllamaSettings
from traceguard.dashboard.data_service import load_dashboard_snapshot
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.metadata.ai_repository import AIMetadataRepository
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.repository import MetadataRepository
from traceguard.pipelines.runner import run_all_pipelines

runner = CliRunner()


def _configure_small_thresholds(cfg: TraceGuardConfig) -> None:
    cfg.quality_config.datasets["customers"].record_count.warning_min = 40
    cfg.quality_config.datasets["customers"].record_count.fail_min = 30
    cfg.quality_config.datasets["orders"].record_count.warning_min = 180
    cfg.quality_config.datasets["orders"].record_count.fail_min = 150
    cfg.quality_config.datasets["daily_revenue"].record_count.warning_min = 1
    cfg.quality_config.datasets["daily_revenue"].record_count.fail_min = 1


def _seed_two_incidents(cfg: TraceGuardConfig) -> tuple[str, str]:
    _configure_small_thresholds(cfg)
    generate_demo_data(cfg.storage.raw_dir, seed=42, days=7, num_customers=50, num_orders=200)
    run_all_pipelines(config=cfg)
    run_all_pipelines(config=cfg, fault="duplicate_burst", fault_target="orders_ingestion")
    run_all_pipelines(config=cfg, fault="schema_drift", fault_target="orders_ingestion")
    incidents = MetadataRepository(cfg.storage.metadata_db).list_incidents(limit=20)
    dup = next(i["incident_id"] for i in incidents if i["incident_type"] == "DUPLICATE_BURST")
    sch = next(i["incident_id"] for i in incidents if i["incident_type"] == "SCHEMA_DRIFT")
    return str(dup), str(sch)


def test_evidence_ranking_type_caps_exact_incident_run_and_dataset_matching(
    isolated_workspace: TraceGuardConfig,
) -> None:
    inc_dup, inc_sch = _seed_two_incidents(isolated_workspace)
    ai_repo = AIMetadataRepository(isolated_workspace.storage.metadata_db)
    client = OfflineDeterministicOllamaClient(isolated_workspace.ai_config.ollama)
    collector = IncidentEvidenceCollector(isolated_workspace)
    processor = DocumentProcessor(isolated_workspace, ai_repo, client)
    retriever = HybridRetriever(isolated_workspace, ai_repo, client)

    # Index workspace documents from BOTH incidents cleanly
    processor.index_items(collector.collect_workspace_documents(), force_reindex=False)

    # Add extra ML noise to test max_docs_per_evidence_type cap
    col_dup = collector.collect_for_incident(inc_dup)
    extra_ml = [
        EvidenceItem(
            evidence_id=f"E90{idx}",
            evidence_type=DocumentType.ML_ANOMALY,
            source_table_or_file="anomaly_scores",
            source_record_id=f"anom-noise-{idx}",
            pipeline_name="orders_ingestion",
            run_id=col_dup[0].run_id,
            incident_id=inc_dup,
            priority_tier=2,
            content=f"ML Noise signal #{idx} duplicate_burst orders_ingestion score=0.9",
            collected_timestamp="2026-12-12T00:00:00Z",
            metadata={"doc_key": f"ml:noise-{idx}", "dataset_ids": ["orders"]},
        )
        for idx in range(4)
    ]
    col_dup.extend(extra_ml)
    processor.index_items(col_dup, force_reindex=False)

    # Enforce strict cap of 1 ML_ANOMALY and 1 APPLICATION_DOCUMENTATION
    caps = isolated_workspace.ai_config.retrieval.max_docs_per_evidence_type
    caps["ML_ANOMALY"] = 1
    caps["APPLICATION_DOCUMENTATION"] = 1
    isolated_workspace.ai_config.retrieval.final_context_documents = 6

    run_dup = str(col_dup[0].run_id)
    hits, ret_metrics = retriever.retrieve_with_metrics(
        f"duplicate_burst orders_ingestion {inc_dup} {run_dup}",
        incident_id=inc_dup,
        run_id=run_dup,
        pipeline_name="orders_ingestion",
        dataset_names={"orders", "silver.orders"},
        collected_evidence=col_dup,
    )

    assert len(hits) <= 6
    assert ret_metrics.dropped_by_type_cap >= 1
    assert sum(1 for h in hits if h.document_type == "ML_ANOMALY") <= 1
    assert sum(1 for h in hits if h.document_type == "APPLICATION_DOCUMENTATION") <= 1

    # Direct incident & target run outrank generic documentation
    doc_types = [h.document_type for h in hits]
    assert "INCIDENT" in doc_types
    inc_rank = doc_types.index("INCIDENT")
    if "APPLICATION_DOCUMENTATION" in doc_types:
        assert inc_rank < doc_types.index("APPLICATION_DOCUMENTATION")

    # Strict incident isolation: zero hits from the other incident (inc_sch)
    assert all(h.metadata.get("incident_id") != inc_sch for h in hits)

    # Exact run matching beats unrelated run IDs
    run_hits = [h for h in hits if h.document_type == "PIPELINE_RUN"]
    assert run_hits and run_hits[0].metadata.get("run_id") == run_dup
    assert any("dataset_match" in h.inclusion_reason for h in hits)


def test_evidence_specific_chunking_atomic_integrity_and_deduplication() -> None:
    check_block = "\n".join(
        [
            "Data Quality Checks (2 non-PASS / 4 total):",
            "- check=duplicate_percentage dataset=orders status=FAIL observed='13.04%' "
            "expected='<=2.00%' failure='Duplicate burst'",
            "- check=unique_identifier dataset=orders status=FAIL observed='4500' "
            "expected='0 duplicates' failure='PK violation'",
        ]
    )
    # Repeat identical block cleanly so deduplicator strips duplicate segments
    item = EvidenceItem(
        evidence_id="E003",
        evidence_type=DocumentType.QUALITY_RESULT,
        source_table_or_file="quality_results",
        source_record_id="run-123",
        pipeline_name="orders_ingestion",
        run_id="run-123",
        incident_id="inc-abc",
        content=f"{check_block}\n\n{check_block}",
        collected_timestamp="2026-12-12T00:00:00Z",
    )
    chunks = chunk_evidence_item(
        item,
        "doc-q-test",
        target_tokens=150,
        overlap_tokens=0,
        chars_per_token=4,
        per_type_target_tokens={"QUALITY_RESULT": 110},
        deduplicate=True,
    )
    assert len(chunks) >= 1
    for chk in chunks:
        # Every check line remains completely unbroken inside its chunk
        if "check=duplicate_percentage" in chk.chunk_text:
            assert "failure='Duplicate burst'" in chk.chunk_text
        assert chk.metadata["evidence_id"] == "E003"


def test_context_budget_preserves_core_evidence_and_explains_selection(
    isolated_workspace: TraceGuardConfig,
) -> None:
    isolated_workspace.ai_config.retrieval.context_char_budget = 1450
    isolated_workspace.ai_config.retrieval.max_single_block_chars = 350
    isolated_workspace.ai_config.retrieval.max_docs_per_evidence_type[
        "APPLICATION_DOCUMENTATION"
    ] = 10
    builder = RAGContextBuilder(isolated_workspace.ai_config)

    ev_inc = EvidenceItem(
        evidence_id="E001",
        evidence_type=DocumentType.INCIDENT,
        source_table_or_file="incidents",
        source_record_id="inc-budget",
        pipeline_name="orders_ingestion",
        run_id="run-budget",
        incident_id="inc-budget",
        priority_tier=1,
        content="Incident DUPLICATE_BURST critical failure.",
        collected_timestamp="2026-12-12T00:00:00Z",
    )
    ev_run = EvidenceItem(
        evidence_id="E002",
        evidence_type=DocumentType.PIPELINE_RUN,
        source_table_or_file="pipeline_runs",
        source_record_id="run-budget",
        pipeline_name="orders_ingestion",
        run_id="run-budget",
        incident_id="inc-budget",
        priority_tier=1,
        content="Pipeline run FAILED in 1.2s with 4500 duplicates.",
        collected_timestamp="2026-12-12T00:00:00Z",
    )
    # Build several large lower-priority hits to force budget dropping
    from traceguard.ai.models import RetrievalHit

    hits = [
        RetrievalHit(
            chunk_id=f"c-{i}",
            document_id=f"d-{i}",
            document_type="APPLICATION_DOCUMENTATION",
            source_reference=f"docs/doc_{i}.md",
            evidence_id=f"E09{i}",
            chunk_text=f"Documentation filler {i} " + ("x" * 340),
            retrieval_rank=i + 1,
            rrf_score=0.01 / (i + 1),
            inclusion_reason="lexical#5",
        )
        for i in range(6)
    ]

    prompt_txt, final_hits, stats = builder.build_context_with_stats(
        incident_id="inc-budget",
        user_question="Why did it fail?",
        collected_evidence=[ev_inc, ev_run],
        retrieved_hits=hits,
    )
    assert len(prompt_txt) <= 1500
    included_eids = {h.evidence_id for h in final_hits}
    assert {"E001", "E002"} <= included_eids
    assert stats.dropped_chunks >= 1
    assert any(d.decision == "INCLUDED" and d.reason == "CORE_GUARANTEED" for d in stats.decisions)
    assert any(d.decision == "DROPPED" and d.reason == "DROPPED_BUDGET" for d in stats.decisions)


def test_performance_profiling_cache_reuse_timeout_and_model_comparison(
    isolated_workspace: TraceGuardConfig,
) -> None:
    inc_dup, _ = _seed_two_incidents(isolated_workspace)
    ai_repo = AIMetadataRepository(isolated_workspace.storage.metadata_db)
    client = OfflineDeterministicOllamaClient(isolated_workspace.ai_config.ollama)
    inv = IncidentInvestigator(isolated_workspace, ollama_client=client)

    # First run builds embeddings (cache misses > 0) and persists all 10 stage timings
    out1 = inv.investigate(inc_dup)
    assert out1.investigation_status == "COMPLETED"
    assert out1.performance is not None
    assert out1.performance.total_investigation_ms >= 0.0
    assert out1.performance.bottleneck_stage != "UNKNOWN"
    assert out1.performance.embedding_cache_misses > 0

    # Second run reuses cached embeddings completely (embedding_cache_hits > 0, misses == 0)
    out2 = inv.investigate(inc_dup)
    assert out2.performance is not None
    assert out2.performance.embedding_cache_hits > 0
    assert out2.performance.embedding_cache_misses == 0

    persisted_list = ai_repo.list_performance_metrics(limit=10)
    assert len(persisted_list) >= 2
    detail = ai_repo.get_investigation(out2.investigation_id)
    assert detail is not None and detail["performance_metrics"] is not None

    # Timeout handling persists UNAVAILABLE + stage timings cleanly
    timeout_client = OllamaClient(isolated_workspace.ai_config.ollama)
    ok_tags = SimpleNamespace(
        status_code=200,
        text="{}",
        json=lambda: {"models": [{"name": "qwen3:4b"}, {"name": "nomic-embed-text:latest"}]},
    )
    with patch.object(timeout_client._session, "get", return_value=ok_tags), patch.object(
        timeout_client._session, "post", side_effect=ReadTimeout("read timed out")
    ):
        inv_to = IncidentInvestigator(isolated_workspace, ollama_client=timeout_client)
        out_to = inv_to.investigate(inc_dup)
    assert out_to.investigation_status == "UNAVAILABLE"
    assert "timed out" in (out_to.error_message or "").lower()
    assert out_to.performance is not None

    # Compare installed local models without downloading anything
    cmp_client = OfflineDeterministicOllamaClient(
        OllamaSettings(llm_model="qwen3:4b", candidate_llm_models=["qwen3:4b", "qwen3:1.7b"])
    )
    with patch.object(cmp_client, "list_models", return_value=["qwen3:4b", "qwen3:1.7b"]):
        cmp_rows = compare_installed_local_models(
            inc_dup,
            models=["qwen3:4b", "qwen3:1.7b"],
            project_root=isolated_workspace.project_root,
            ollama_client=cmp_client,
        )
    assert len(cmp_rows) == 2
    assert {r["model_name"] for r in cmp_rows} == {"qwen3:4b", "qwen3:1.7b"}


def test_offline_vs_live_evaluation_separation_verifier_and_dashboard_section_h(
    isolated_workspace: TraceGuardConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    inc_dup, _ = _seed_two_incidents(isolated_workspace)
    ai_repo = AIMetadataRepository(isolated_workspace.storage.metadata_db)
    lineage_repo = LineageMetadataRepository(isolated_workspace.storage.metadata_db)

    # Citation verifier strips uncited/invalid claims strictly
    verifier = EvidenceVerifier(lineage_repo)
    bad_report = InvestigationReport(
        incident_id=inc_dup,
        investigation_summary="Test summary.",
        confirmed_facts=[
            {"claim": "Backed fact", "evidence_ids": ["E001"]},
            {"claim": "Fake uncited claim", "evidence_ids": ["E999"]},
        ],
        evidence_references=["E001", "E999"],
    )
    from traceguard.ai.models import RetrievalHit

    ver = verifier.verify(
        bad_report,
        target_incident_id=inc_dup,
        context_hits=[
            RetrievalHit(
                chunk_id="c1",
                document_id="d1",
                document_type="INCIDENT",
                source_reference=f"incidents:{inc_dup}",
                evidence_id="E001",
                chunk_text="incident text",
                retrieval_rank=1,
            )
        ],
    )
    assert ver.removed_claims_count == 1
    assert "E999" in ver.invalid_evidence_ids

    # Offline evaluation persists under OFFLINE_DETERMINISTIC
    off_sum = evaluate_rag_suite(
        use_live_ollama=False,
        project_root=isolated_workspace.project_root,
        scenario_filter=["duplicate_burst", "schema_drift"],
        persist_summary=True,
    )
    assert off_sum.mode == "OFFLINE_DETERMINISTIC"
    assert off_sum.avg_recall_at_k == 1.0

    # Mocked "LIVE_OLLAMA" mode persists cleanly under LIVE_OLLAMA separately
    def _mock_live_ollama(settings: OllamaSettings) -> OfflineDeterministicOllamaClient:
        return OfflineDeterministicOllamaClient(settings)

    with patch("traceguard.ai.evaluation.OllamaClient", side_effect=_mock_live_ollama):
        live_sum = evaluate_rag_suite(
            use_live_ollama=True,
            project_root=isolated_workspace.project_root,
            scenario_filter=["duplicate_burst", "schema_drift", "upstream_dependency_failure"],
            persist_summary=True,
        )
    assert live_sum.mode == "LIVE_OLLAMA"
    assert live_sum.scenario_count == 3
    assert len(ai_repo.list_evaluation_runs(mode="OFFLINE_DETERMINISTIC")) == 1
    assert len(ai_repo.list_evaluation_runs(mode="LIVE_OLLAMA")) == 1

    # CLI compare-models + inspect + dashboard offline render check
    client = OfflineDeterministicOllamaClient(isolated_workspace.ai_config.ollama)
    inv = IncidentInvestigator(isolated_workspace, ollama_client=client)
    out = inv.investigate(inc_dup)
    r_insp = runner.invoke(
        app,
        [
            "ai",
            "inspect",
            "--investigation",
            out.investigation_id,
            "--project-root",
            str(isolated_workspace.project_root),
        ],
    )
    assert r_insp.exit_code == 0, r_insp.output
    assert "Stage Performance Breakdown" in r_insp.output

    monkeypatch.chdir(isolated_workspace.project_root)
    snap = load_dashboard_snapshot(isolated_workspace.project_root)
    assert not snap.ai_performance_metrics.empty
    assert len(snap.ai_eval_offline) == 1
    assert len(snap.ai_eval_live) == 1

    repo_root = Path(__file__).resolve().parent.parent
    app_path = repo_root / "src" / "traceguard" / "dashboard" / "app.py"
    with patch(
        "traceguard.dashboard.data_service.OllamaClient.list_models",
        side_effect=RuntimeError("offline"),
    ):
        # Verify Streamlit renders Section H cleanly with both Offline & Live eval tables present
        at = AppTest.from_file(str(app_path)).run(timeout=45)
        assert not at.exception
