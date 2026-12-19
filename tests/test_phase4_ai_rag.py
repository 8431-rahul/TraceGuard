"""Phase 4 tests for local Ollama client, RAG indexing, retrieval, verifier, CLI, & UI."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pytest
from requests import ConnectionError as RequestsConnectionError
from streamlit.testing.v1 import AppTest
from typer.testing import CliRunner

from traceguard.ai.context_builder import RAGContextBuilder
from traceguard.ai.document_processor import (
    DocumentProcessor,
    build_document_id,
    chunk_evidence_item,
)
from traceguard.ai.evaluation import OfflineDeterministicOllamaClient, evaluate_rag_suite
from traceguard.ai.evidence_collector import IncidentEvidenceCollector
from traceguard.ai.evidence_verifier import EvidenceVerifier
from traceguard.ai.investigator import IncidentInvestigator
from traceguard.ai.models import DocumentType, EvidenceItem, InvestigationReport, RetrievalHit
from traceguard.ai.ollama_client import (
    OllamaClient,
    OllamaModelNotInstalledError,
    OllamaResponseError,
    OllamaUnavailableError,
)
from traceguard.ai.redaction import redact_text
from traceguard.ai.retriever import HybridRetriever
from traceguard.cli import app
from traceguard.config.loader import TraceGuardConfig
from traceguard.config.models import (
    AIRedactionSettings,
    DetectorOperationalStatus,
    OllamaSettings,
)
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.metadata.ai_repository import (
    AIMetadataRepository,
    decode_embedding,
    encode_embedding,
)
from traceguard.metadata.database import initialize_database
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.ml_repository import (
    AnomalyMetadataRepository,
    AnomalyScoreRecord,
    TelemetryObservationRecord,
)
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


def test_ollama_client_localhost_guard_status_missing_model_and_errors() -> None:
    with pytest.raises(ValueError, match="localhost"):
        OllamaSettings(base_url="https://api.openai.com/v1")

    client = OllamaClient(OllamaSettings())

    # 1. Unavailable connection
    with patch.object(client._session, "get", side_effect=RequestsConnectionError("refused")):
        st = client.check_status()
        assert st.available is False
        assert "ollama pull qwen3:4b" in (st.manual_install_hint or "")

    # 2. Installed models check + missing model error
    ok_tags = SimpleNamespace(
        status_code=200,
        text="{}",
        json=lambda: {"models": [{"name": "nomic-embed-text:latest"}]},
    )
    with patch.object(client._session, "get", return_value=ok_tags):
        st2 = client.check_status()
        assert st2.available is True
        assert st2.embedding_installed is True
        assert st2.llm_installed is False
        with pytest.raises(OllamaModelNotInstalledError, match="ollama pull qwen3:4b"):
            client.ensure_model_installed("qwen3:4b")

    # 3. Embedding API valid, bounded input, and malformed errors
    def _fake_post(url: str, json: dict, timeout: int):
        _ = timeout
        if url.endswith("/api/embed"):
            assert len(json["input"][0]) <= client.settings.max_embedding_input_chars
            return SimpleNamespace(
                status_code=200,
                text="{}",
                json=lambda: {"embeddings": [[0.1, 0.2, 0.3] for _ in json["input"]]},
            )
        return SimpleNamespace(
            status_code=200,
            text="{}",
            json=lambda: {"message": {"content": "hello"}},
        )

    with patch.object(client._session, "post", side_effect=_fake_post):
        vecs = client.embed_texts(["x" * 9000], verify_model=False)
        assert len(vecs) == 1 and vecs[0] == [0.1, 0.2, 0.3]
        reply = client.chat([{"role": "user", "content": "hi"}], verify_model=False)
        assert reply == "hello"

    bad_resp = SimpleNamespace(status_code=200, text="bad", json=lambda: {"unexpected": 1})
    with patch.object(client._session, "post", return_value=bad_resp):
        with pytest.raises(OllamaResponseError):
            client.embed_texts(["hello"], verify_model=False)
        with pytest.raises(OllamaResponseError):
            client.chat([{"role": "user", "content": "hi"}], verify_model=False)

    with patch.object(
        client._session, "post", side_effect=RequestsConnectionError("timed out")
    ):
        with pytest.raises(OllamaUnavailableError):
            client.chat([{"role": "user", "content": "hi"}], verify_model=False)


def test_evidence_collection_redaction_ml_filtering_and_no_raw_business_rows(
    isolated_workspace: TraceGuardConfig,
) -> None:
    _configure_small_thresholds(isolated_workspace)
    generate_demo_data(
        isolated_workspace.storage.raw_dir, seed=42, days=7, num_customers=50, num_orders=200
    )
    run_all_pipelines(config=isolated_workspace)
    run_all_pipelines(
        config=isolated_workspace, fault="duplicate_burst", fault_target="orders_ingestion"
    )

    meta_repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    ml_repo = AnomalyMetadataRepository(isolated_workspace.storage.metadata_db)
    orders_inc = next(
        i for i in meta_repo.list_incidents() if i["pipeline_name"] == "orders_ingestion"
    )

    # Record one DISABLED detector output and one ADVISORY_ONLY output linked to same run
    ml_repo.upsert_telemetry_observations(
        [
            TelemetryObservationRecord(
                observation_id="obs-1",
                observation_kind="PIPELINE",
                pipeline_name="orders_ingestion",
                observation_timestamp="2026-12-12T00:00:00Z",
                observation_date="2026-12-12",
                source_type="LIVE",
                scenario_name="observed",
            ),
            TelemetryObservationRecord(
                observation_id="obs-2",
                observation_kind="PIPELINE",
                pipeline_name="orders_ingestion",
                observation_timestamp="2026-12-12T00:00:01Z",
                observation_date="2026-12-12",
                source_type="LIVE",
                scenario_name="observed",
            ),
        ]
    )
    ml_repo.upsert_anomaly_scores(
        [
            AnomalyScoreRecord(
                anomaly_id="anom-disabled-1",
                observation_id="obs-1",
                pipeline_name="orders_ingestion",
                detector_name="statistical_robust_z",
                model_version="v1",
                anomaly_score=9.9,
                configured_threshold=3.5,
                severity="CRITICAL",
                anomaly_type="LATENCY_SPIKE",
                is_anomaly=1,
                detector_operational_status=DetectorOperationalStatus.DISABLED.value,
                detection_timestamp="2026-12-12T00:00:00Z",
                explanation="Should never appear in AI incident evidence.",
                recommended_investigation="None",
                detection_source="live_scoring",
                source_type="LIVE",
                incident_id=orders_inc["incident_id"],
            ),
            AnomalyScoreRecord(
                anomaly_id="anom-advisory-1",
                observation_id="obs-2",
                pipeline_name="orders_ingestion",
                detector_name="statistical_robust_z",
                model_version="v1",
                anomaly_score=4.2,
                configured_threshold=3.5,
                severity="MEDIUM",
                anomaly_type="VOLUME_DROP",
                is_anomaly=1,
                detector_operational_status=DetectorOperationalStatus.ADVISORY_ONLY.value,
                detection_timestamp="2026-12-12T00:00:01Z",
                explanation="Advisory observation only.",
                recommended_investigation="Check row count.",
                detection_source="live_scoring",
                source_type="LIVE",
                incident_id=orders_inc["incident_id"],
            ),
        ]
    )

    # Verify redaction helper directly
    redacted = redact_text(
        "Contact jane.doe@example.com or 555-123-4567 token=secret_key_998877",
        AIRedactionSettings(),
    )
    assert "[REDACTED_EMAIL]" in redacted
    assert "[REDACTED_PHONE]" in redacted
    assert "[REDACTED_SECRET]" in redacted

    collector = IncidentEvidenceCollector(isolated_workspace)
    items = collector.collect_for_incident(orders_inc["incident_id"])
    assert len(items) >= 5
    assert [it.evidence_id for it in items] == [f"E{i:03d}" for i in range(1, len(items) + 1)]

    types = {it.evidence_type for it in items}
    assert {
        DocumentType.INCIDENT,
        DocumentType.PIPELINE_RUN,
        DocumentType.QUALITY_RESULT,
        DocumentType.LINEAGE,
    } <= types

    joined = "\n".join(it.content for it in items)
    assert "anom-disabled-1" not in joined
    assert "anom-advisory-1" in joined and "ADVISORY_ONLY" in joined
    # Ensure no raw customer email from raw CSV leaked into RAG documents
    assert "@example" not in joined


def test_chunking_incremental_indexing_fts5_vectors_hybrid_and_context_limits(
    isolated_workspace: TraceGuardConfig,
) -> None:
    _configure_small_thresholds(isolated_workspace)
    generate_demo_data(
        isolated_workspace.storage.raw_dir, seed=42, days=7, num_customers=50, num_orders=200
    )
    run_all_pipelines(
        config=isolated_workspace, fault="null_spike", fault_target="orders_ingestion"
    )

    ai_repo = AIMetadataRepository(isolated_workspace.storage.metadata_db)
    assert ai_repo.fts5_enabled is True  # Python 3.12 Windows SQLite includes FTS5

    # Compact binary vector encode/decode check
    vec_bytes = encode_embedding([0.5, -0.25, 0.75])
    assert len(vec_bytes) == 12  # 3 * float32 bytes
    assert np.allclose(decode_embedding(vec_bytes), np.array([0.5, -0.25, 0.75], dtype=np.float32))

    # Multi-chunk splitting with overlap on long evidence
    long_lines = "\n".join(f"metric_key_{i}=value_{i} operational_detail" for i in range(120))
    long_item = EvidenceItem(
        evidence_id="E001",
        evidence_type=DocumentType.LOG_EVENT,
        source_table_or_file="logs/traceguard.log",
        source_record_id="run-x",
        pipeline_name="orders_ingestion",
        content=long_lines,
        collected_timestamp="2026-12-12T00:00:00Z",
    )
    chunks = chunk_evidence_item(
        long_item, build_document_id(long_item), target_tokens=150, overlap_tokens=30
    )
    assert len(chunks) >= 2
    assert "metric_key_0=" in chunks[0].chunk_text

    # Incremental indexing: 1st pass indexes, 2nd pass skips unchanged
    client = OfflineDeterministicOllamaClient(isolated_workspace.ai_config.ollama)
    processor = DocumentProcessor(isolated_workspace, ai_repo, client)
    collector = IncidentEvidenceCollector(isolated_workspace)
    meta_repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    orders_inc = next(
        i for i in meta_repo.list_incidents() if i["pipeline_name"] == "orders_ingestion"
    )
    items = collector.collect_for_incident(orders_inc["incident_id"])

    sum1 = processor.index_items(items)
    assert sum1.documents_indexed == len(items)
    assert sum1.documents_skipped == 0

    sum2 = processor.index_items(items)
    assert sum2.documents_indexed == 0
    assert sum2.documents_skipped == len(items)
    assert len(ai_repo.list_index_history()) == 2

    # Hybrid retrieval + context budget bound
    retriever = HybridRetriever(isolated_workspace, ai_repo, client)
    hits = retriever.retrieve(
        "null percentage orders_ingestion failure",
        incident_id=orders_inc["incident_id"],
        pipeline_name="orders_ingestion",
        collected_evidence=items,
    )
    assert len(hits) <= isolated_workspace.ai_config.retrieval.final_context_documents
    assert any(h.document_type == DocumentType.QUALITY_RESULT.value for h in hits)

    tiny_ai_cfg = isolated_workspace.ai_config.model_copy(deep=True)
    tiny_ai_cfg.ollama.max_context_tokens = 2500
    tiny_ai_cfg.ollama.max_output_tokens = 500
    ctx_builder = RAGContextBuilder(tiny_ai_cfg)
    ctx_text, bound_hits = ctx_builder.build_context(
        incident_id=orders_inc["incident_id"],
        user_question="Why did null_spike fail?",
        collected_evidence=items,
        retrieved_hits=hits,
    )
    assert len(ctx_text) <= (2500 - 500) * tiny_ai_cfg.chunking.chars_per_token_estimate + 500
    assert len(bound_hits) >= 1


def test_response_validation_repair_verifier_warnings_and_persistence(
    isolated_workspace: TraceGuardConfig,
) -> None:
    _configure_small_thresholds(isolated_workspace)
    generate_demo_data(
        isolated_workspace.storage.raw_dir, seed=42, days=7, num_customers=50, num_orders=200
    )
    run_all_pipelines(config=isolated_workspace)
    run_all_pipelines(
        config=isolated_workspace, fault="duplicate_burst", fault_target="orders_ingestion"
    )

    meta_repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    lineage_repo = LineageMetadataRepository(isolated_workspace.storage.metadata_db)
    orders_inc = next(
        i for i in meta_repo.list_incidents() if i["pipeline_name"] == "orders_ingestion"
    )
    inc_id = orders_inc["incident_id"]

    # 1. Verifier rejects invalid evidence IDs, uncited claims, false corruption, & prod claims
    verifier = EvidenceVerifier(lineage_repo)
    context_hits = [
        RetrievalHit(
            chunk_id="c1",
            document_id="d1",
            document_type="INCIDENT",
            source_reference="incidents:1",
            evidence_id="E001",
            chunk_text="orders_ingestion duplicate_burst failed on SYNTHETIC_DEMO",
            retrieval_rank=1,
        )
    ]
    bad_report = InvestigationReport(
        incident_id="wrong-id",
        investigation_summary=(
            "I have executed recovery automatically on real production customers."
        ),
        confirmed_facts=[
            {"claim": "orders_ingestion duplicate_burst failed.", "evidence_ids": ["E001"]},
            {"claim": "Uncited claim without proof.", "evidence_ids": ["E999"]},
            {"claim": "gold.daily_revenue is corrupted.", "evidence_ids": ["E001"]},
        ],
        root_cause_hypotheses=[
            {
                "hypothesis": "High confidence without citation",
                "confidence": "HIGH",
                "supporting_evidence": ["E888"],
            }
        ],
        downstream_impact=[
            {
                "asset_id": "gold.daily_revenue",
                "impact_classification": "CONFIRMED_IMPACTED",
                "operational_status": "OUTPUT_NOT_REFRESHED",
                "details": "Model overstated impact",
                "evidence_ids": ["E001"],
            }
        ],
        evidence_references=["E001", "E999"],
    )
    v_res = verifier.verify(
        bad_report,
        target_incident_id=inc_id,
        context_hits=context_hits,
        business_data_provenance="SYNTHETIC_DEMO",
    )
    assert v_res.validation_status == "PASSED_WITH_WARNINGS"
    assert "E999" in v_res.invalid_evidence_ids
    assert v_res.removed_claims_count >= 2
    assert v_res.sanitized_report.incident_id == inc_id
    assert len(v_res.sanitized_report.confirmed_facts) == 1
    assert (
        v_res.sanitized_report.downstream_impact[0].impact_classification
        == "POTENTIALLY_IMPACTED"
    )

    # 2. Investigator repair loop: 1st invalid JSON -> 2nd repaired JSON -> COMPLETED & persisted
    class _RepairOllamaClient(OfflineDeterministicOllamaClient):
        def __init__(self, settings: OllamaSettings) -> None:
            super().__init__(settings)
            self.calls = 0

        def chat(self, messages, *, model=None, json_schema=None, verify_model=True) -> str:
            self.calls += 1
            if self.calls == 1:
                return "{not valid json"
            return super().chat(
                messages, model=model, json_schema=json_schema, verify_model=verify_model
            )

    repair_client = _RepairOllamaClient(isolated_workspace.ai_config.ollama)
    investigator = IncidentInvestigator(isolated_workspace, ollama_client=repair_client)
    outcome = investigator.investigate(inc_id)
    assert outcome.investigation_status == "COMPLETED"
    assert repair_client.calls == 2
    assert outcome.report is not None and outcome.report.incident_id == inc_id

    ai_repo = AIMetadataRepository(isolated_workspace.storage.metadata_db)
    hist = ai_repo.list_investigations(incident_id=inc_id)
    assert len(hist) == 1
    detail = ai_repo.get_investigation(outcome.investigation_id)
    assert detail is not None and len(detail["evidence_rows"]) >= 1


def test_cli_dashboard_offline_fallback_migration_and_rag_eval(
    isolated_workspace: TraceGuardConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure_small_thresholds(isolated_workspace)
    generate_demo_data(
        isolated_workspace.storage.raw_dir, seed=42, days=7, num_customers=50, num_orders=200
    )
    run_all_pipelines(
        config=isolated_workspace, fault="schema_drift", fault_target="orders_ingestion"
    )

    meta_repo = MetadataRepository(isolated_workspace.storage.metadata_db)
    inc_id = meta_repo.list_incidents()[0]["incident_id"]
    root_arg = str(isolated_workspace.project_root)

    # Mock OllamaClient globally in ai_cli for CLI commands
    with patch(
        "traceguard.ai_cli.OllamaClient",
        side_effect=lambda settings: OfflineDeterministicOllamaClient(settings),
    ), patch(
        "traceguard.ai.investigator.OllamaClient",
        side_effect=lambda settings: OfflineDeterministicOllamaClient(settings),
    ):
        r_status = runner.invoke(app, ["ai", "status", "--project-root", root_arg])
        assert r_status.exit_code == 0, r_status.output
        assert "Available:  YES" in r_status.output

        r_models = runner.invoke(app, ["ai", "models", "--project-root", root_arg])
        assert r_models.exit_code == 0, r_models.output
        assert "qwen3:4b" in r_models.output

        r_idx = runner.invoke(app, ["ai", "index", "--project-root", root_arg])
        assert r_idx.exit_code == 0, r_idx.output
        assert "Indexing complete" in r_idx.output

        r_idx_st = runner.invoke(app, ["ai", "index-status", "--project-root", root_arg])
        assert r_idx_st.exit_code == 0, r_idx_st.output

        r_inv = runner.invoke(
            app, ["ai", "investigate", "--incident", inc_id, "--project-root", root_arg]
        )
        assert r_inv.exit_code == 0, r_inv.output
        assert inc_id in r_inv.output

        r_hist = runner.invoke(
            app, ["ai", "history", "--incident", inc_id, "--project-root", root_arg]
        )
        assert r_hist.exit_code == 0, r_hist.output
        assert inc_id in r_hist.output

        ai_repo = AIMetadataRepository(isolated_workspace.storage.metadata_db)
        inv_id = ai_repo.list_investigations(incident_id=inc_id)[0]["investigation_id"]
        r_insp = runner.invoke(
            app, ["ai", "inspect", "--investigation", inv_id, "--project-root", root_arg]
        )
        assert r_insp.exit_code == 0, r_insp.output
        assert inv_id in r_insp.output

        r_reidx = runner.invoke(app, ["ai", "reindex", "--project-root", root_arg])
        assert r_reidx.exit_code == 0, r_reidx.output

    # Dashboard renders cleanly even when Ollama is offline
    monkeypatch.chdir(isolated_workspace.project_root)
    repo_root = Path(__file__).resolve().parent.parent
    app_path = repo_root / "src" / "traceguard" / "dashboard" / "app.py"
    with patch(
        "traceguard.dashboard.data_service.OllamaClient.list_models",
        side_effect=OllamaUnavailableError("Offline for test"),
    ):
        at_off = AppTest.from_file(str(app_path), default_timeout=30).run()
        assert not at_off.exception, f"Offline dashboard raised: {at_off.exception}"
        assert any("H. AI Incident Intelligence" in h.value for h in at_off.header)

    # Dashboard renders cleanly with mocked online Ollama & saved investigations
    with patch(
        "traceguard.dashboard.data_service.OllamaClient",
        side_effect=lambda settings: OfflineDeterministicOllamaClient(settings),
    ):
        at_on = AppTest.from_file(str(app_path), default_timeout=30).run()
        assert not at_on.exception, f"Online dashboard raised: {at_on.exception}"

    # Verify offline 6-scenario RAG retrieval & response evaluation metrics
    eval_summary = evaluate_rag_suite(use_live_ollama=False)
    assert eval_summary.scenario_count == 6
    assert eval_summary.avg_recall_at_k > 0.7
    assert eval_summary.incident_filtering_accuracy == 1.0
    assert eval_summary.schema_validity_rate == 1.0
    assert eval_summary.avg_citation_validity_rate == 1.0
    assert eval_summary.avg_unsupported_claim_rate == 0.0

    # Verify DB migration preserves existing incidents on legacy schema
    legacy_db = isolated_workspace.project_root / "legacy_p31.db"
    with sqlite3.connect(legacy_db) as conn:
        conn.executescript(
            """
            CREATE TABLE pipeline_definitions (
                pipeline_name TEXT PRIMARY KEY, dataset_name TEXT NOT NULL,
                description TEXT NOT NULL, depends_on_json TEXT NOT NULL,
                config_json TEXT NOT NULL, updated_at TEXT NOT NULL
            );
            CREATE TABLE pipeline_runs (
                run_id TEXT PRIMARY KEY, pipeline_name TEXT NOT NULL,
                execution_status TEXT NOT NULL, start_timestamp TEXT NOT NULL
            );
            CREATE TABLE quality_results (
                check_id INTEGER PRIMARY KEY, run_id TEXT NOT NULL,
                check_name TEXT NOT NULL, dataset_name TEXT NOT NULL,
                check_status TEXT NOT NULL, observed_value TEXT NOT NULL,
                expected_value TEXT NOT NULL, failure_message TEXT, executed_at TEXT NOT NULL
            );
            CREATE TABLE incidents (
                incident_id TEXT PRIMARY KEY, pipeline_name TEXT NOT NULL, run_id TEXT NOT NULL,
                incident_type TEXT NOT NULL, severity TEXT NOT NULL, description TEXT NOT NULL,
                observed_at TEXT NOT NULL, incident_status TEXT NOT NULL, evidence_json TEXT
            );
            INSERT INTO incidents VALUES (
                'inc-keep', 'orders_ingestion', 'r1', 'NULL_SPIKE', 'HIGH', 'desc',
                '2026-12-01T00:00:00Z', 'OPEN', '{}'
            );
            """
        )
    initialize_database(legacy_db)
    with sqlite3.connect(legacy_db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM incidents").fetchone()[0] == 1
        ai_tables = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND (name LIKE 'ai_%' OR name LIKE 'rag_%')"
            ).fetchall()
        }
        assert {
            "ai_investigations",
            "ai_investigation_evidence",
            "ai_investigation_responses",
            "rag_documents",
            "rag_chunks",
            "rag_index_history",
        } <= ai_tables
