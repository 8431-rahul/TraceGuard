"""Data access layer separating dashboard UI from SQLite and Parquet logic."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from traceguard.ai.evaluation import RAGEvaluationSummary, evaluate_rag_suite
from traceguard.ai.evidence_collector import IncidentEvidenceCollector
from traceguard.ai.investigator import IncidentInvestigator
from traceguard.ai.models import OllamaStatus
from traceguard.ai.ollama_client import OllamaClient
from traceguard.anomaly_detection.scoring import AnomalyScoringService
from traceguard.config.loader import TraceGuardConfig, load_config
from traceguard.config.models import DetectorOperationalStatus
from traceguard.lineage.column_lineage import ColumnLineageService
from traceguard.lineage.graph import LineageGraph
from traceguard.lineage.impact_analyzer import ImpactAnalyzer
from traceguard.lineage.service import LineageService
from traceguard.metadata.ai_repository import AIMetadataRepository
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.ml_repository import AnomalyMetadataRepository
from traceguard.metadata.repository import MetadataRepository
from traceguard.monitoring.health import SystemHealthReport, collect_system_health
from traceguard.recovery.audit import RecoveryMetadataRepository
from traceguard.recovery.service import RecoveryService
from traceguard.spark_engine.metrics import SparkMetadataRepository
from traceguard.spark_engine.runtime import inspect_spark_runtime_status
from traceguard.spark_engine.service import SparkLakehouseService
from traceguard.spark_engine.streaming_service import SparkStreamingService
from traceguard.storage.parquet_io import read_parquet, summarize_gold_metrics_duckdb
from traceguard.streaming.service import StreamingService


@dataclass(frozen=True)
class DashboardSnapshot:
    """All live operational metrics and tables rendered by the Streamlit dashboard."""

    overview: dict[str, Any]
    latest_pipelines: pd.DataFrame
    incidents: pd.DataFrame
    quality_history: pd.DataFrame
    run_history: pd.DataFrame
    gold_summary: dict[str, Any]
    gold_daily_revenue: pd.DataFrame
    ml_models: pd.DataFrame
    ml_anomalies: pd.DataFrame
    ml_evaluations: pd.DataFrame
    ml_summary: dict[str, Any]
    live_readiness: pd.DataFrame
    business_completeness: dict[str, Any]
    excluded_partial_days: pd.DataFrame
    governance_table: pd.DataFrame
    governance_warnings: list[str]
    provenance_summary: dict[str, Any]
    lineage_datasets: pd.DataFrame
    lineage_versions: pd.DataFrame
    lineage_column_mappings: pd.DataFrame
    lineage_incident_impacts: pd.DataFrame
    lineage_graph_data: dict[str, Any]
    ai_service_status: OllamaStatus
    ai_index_summary: dict[str, Any]
    ai_investigations: pd.DataFrame
    ai_performance_metrics: pd.DataFrame
    ai_eval_offline: list[dict[str, Any]]
    ai_eval_live: list[dict[str, Any]]
    ai_retrieval_config: dict[str, Any]
    recovery_overview: dict[str, int]
    recovery_plans: pd.DataFrame
    recovery_approvals: pd.DataFrame
    recovery_executions: pd.DataFrame
    recovery_artifacts: pd.DataFrame
    recovery_audit_events: pd.DataFrame
    streaming_snapshot: dict[str, Any]
    lakehouse_snapshot: dict[str, Any]
    lakehouse_streaming_snapshot: dict[str, Any]


def load_dashboard_snapshot(project_root: Path | None = None) -> DashboardSnapshot:
    """Load live operational metadata from SQLite and Gold analytics via DuckDB."""
    cfg: TraceGuardConfig = load_config(project_root)
    repo = MetadataRepository(cfg.storage.metadata_db)
    repo.upsert_pipeline_definitions(cfg.pipelines_config.pipelines)

    overview = repo.get_overview_stats()
    latest_rows = repo.get_latest_runs_per_pipeline()
    incident_rows = repo.list_incidents(limit=200)
    quality_rows = repo.list_quality_results(limit=500)
    run_rows = repo.list_runs(limit=200)

    gold_cfg = cfg.pipelines_config.pipelines.get("daily_revenue_mart")
    gold_file = cfg.storage.gold_dir / (
        gold_cfg.gold_file if gold_cfg and gold_cfg.gold_file else "daily_revenue.parquet"
    )
    gold_summary = summarize_gold_metrics_duckdb(gold_file)
    gold_df = read_parquet(gold_file) if gold_file.is_file() else pd.DataFrame()

    ml_repo = AnomalyMetadataRepository(cfg.storage.metadata_db)
    ml_models_list = ml_repo.list_anomaly_models(limit=50)
    ml_anomalies_list = ml_repo.list_anomaly_scores(anomalies_only=True, limit=500)
    ml_evals_list = ml_repo.list_anomaly_evaluations(limit=50)

    scoring_svc = AnomalyScoringService(cfg)
    readiness_list = scoring_svc.assess_live_readiness()
    readiness_df = pd.DataFrame(
        [
            {
                "Stream": r.pipeline_name,
                "Kind": r.stream_kind,
                "Available Live Obs": r.available_observations,
                "Minimum Required": r.minimum_required,
                "Live Model Trained": "YES" if r.live_model_trained else "NO",
                "Readiness Status": r.status,
                "Details": r.message,
            }
            for r in readiness_list
        ]
    )

    live_biz_rows = ml_repo.list_telemetry_observations(
        observation_kind="BUSINESS",
        source_type="LIVE",
        ascending=True,
        limit=1000,
    )
    complete_days = [r for r in live_biz_rows if int(r.get("is_complete_day") or 0) == 1]
    excluded_days = [r for r in live_biz_rows if int(r.get("is_complete_day") or 0) == 0]
    business_completeness = {
        "total_business_days": len(live_biz_rows),
        "complete_business_days": len(complete_days),
        "excluded_partial_days": len(excluded_days),
        "timezone": cfg.anomaly_config.business_metrics_detector.timezone_name,
    }
    excluded_df = pd.DataFrame(
        [
            {
                "Date (UTC)": r["observation_date"],
                "Orders": r.get("total_orders") or 0,
                "Revenue": r.get("total_revenue") or 0.0,
                "Coverage (hrs)": r.get("source_coverage_hours"),
                "Exclusion Reason": r.get("completeness_reason") or "Partial day coverage",
            }
            for r in excluded_days
        ]
    )

    active_trained = [
        m for m in ml_models_list if m.get("is_active") == 1 and m.get("status") == "TRAINED"
    ]
    sim_models = [m for m in active_trained if m.get("training_source_type") == "SIMULATED"]
    live_models = [m for m in active_trained if m.get("training_source_type") == "LIVE"]
    high_sev = sum(
        1 for a in ml_anomalies_list if a.get("severity") in {"HIGH", "CRITICAL"}
    )
    med_sev = sum(1 for a in ml_anomalies_list if a.get("severity") == "MEDIUM")
    sim_count = sum(1 for a in ml_anomalies_list if a.get("source_type") == "SIMULATED")
    live_count = sum(1 for a in ml_anomalies_list if a.get("source_type") == "LIVE")

    eval_by_pair: dict[tuple[str, str], dict[str, Any]] = {}
    for ev in ml_evals_list:
        key = (str(ev["pipeline_name"]), str(ev["detector_name"]))
        if key not in eval_by_pair:
            eval_by_pair[key] = ev

    model_by_pipe: dict[str, dict[str, Any]] = {}
    for m in ml_models_list:
        if m.get("training_source_type") == "SIMULATED" and m.get("is_active") == 1:
            model_by_pipe.setdefault(str(m["pipeline_name"]), m)

    target_fpr = float(cfg.anomaly_config.governance.target_false_positive_rate)
    gov_rows: list[dict[str, Any]] = []
    governance_warnings: list[str] = []
    for pipe_name, detector_map in cfg.anomaly_config.governance.policies.items():
        for det_name in detector_map:
            op_status = cfg.anomaly_config.detector_status(pipe_name, det_name)
            eval_pipe = (
                "daily_revenue_mart (business)"
                if pipe_name == "daily_revenue_mart"
                and det_name == "business_metrics_robust_z"
                else pipe_name
            )
            ev_row = eval_by_pair.get((eval_pipe, det_name))
            m_row = model_by_pipe.get(pipe_name) if det_name == "isolation_forest" else None

            cal_fpr = (
                ev_row.get("observed_calibration_fpr")
                if ev_row is not None
                else (m_row.get("observed_calibration_fpr") if m_row is not None else None)
            )
            holdout_fpr = ev_row.get("false_positive_rate") if ev_row is not None else None
            cal_obs = (
                ev_row.get("calibration_observation_count")
                if ev_row is not None
                else (m_row.get("calibration_observation_count") if m_row is not None else 0)
            )
            holdout_obs = ev_row.get("total_test_observations") if ev_row is not None else 0
            cal_status = (
                ev_row.get("calibration_status")
                if ev_row is not None and ev_row.get("calibration_status")
                else (
                    m_row.get("calibration_status")
                    if m_row is not None and m_row.get("calibration_status")
                    else "NOT_EVALUATED"
                )
            )

            gov_rows.append(
                {
                    "Pipeline": pipe_name,
                    "Detector": det_name,
                    "Operational Status": op_status.value,
                    "Target FP Rate": target_fpr,
                    "Observed Calibration FPR": cal_fpr,
                    "Holdout FPR": holdout_fpr,
                    "Calibration Obs": int(cal_obs or 0),
                    "Holdout Obs": int(holdout_obs or 0),
                    "Calibration Status": cal_status,
                }
            )

            if op_status == DetectorOperationalStatus.ACTIVE:
                if cal_status == "INSUFFICIENT_CALIBRATION":
                    governance_warnings.append(
                        f"{pipe_name}/{det_name} is ACTIVE with INSUFFICIENT_CALIBRATION."
                    )
                if cal_fpr is not None and float(cal_fpr) > target_fpr:
                    governance_warnings.append(
                        f"{pipe_name}/{det_name} is ACTIVE with calibration FPR "
                        f"{float(cal_fpr):.3f} > target {target_fpr:.2f}."
                    )
                if holdout_fpr is not None and float(holdout_fpr) > target_fpr:
                    governance_warnings.append(
                        f"{pipe_name}/{det_name} is ACTIVE with holdout FPR "
                        f"{float(holdout_fpr):.3f} > target {target_fpr:.2f}."
                    )

    provenance_summary = {
        "configured_execution_provenance": (
            cfg.anomaly_config.provenance.execution_observation_provenance.value
        ),
        "configured_business_data_provenance": (
            cfg.anomaly_config.provenance.business_data_provenance.value
        ),
        "simulated_telemetry_anomalies": sum(
            1
            for a in ml_anomalies_list
            if a.get("execution_provenance") == "SIMULATED_TELEMETRY"
        ),
        "observed_local_anomalies": sum(
            1
            for a in ml_anomalies_list
            if a.get("execution_provenance") == "OBSERVED_LOCAL_EXECUTION"
        ),
        "production_execution_anomalies": sum(
            1
            for a in ml_anomalies_list
            if a.get("execution_provenance") == "PRODUCTION_EXECUTION"
        ),
        "synthetic_demo_anomalies": sum(
            1
            for a in ml_anomalies_list
            if a.get("business_data_provenance") == "SYNTHETIC_DEMO"
        ),
        "public_data_anomalies": sum(
            1
            for a in ml_anomalies_list
            if a.get("business_data_provenance") == "PUBLIC_DATA"
        ),
        "production_data_anomalies": sum(
            1
            for a in ml_anomalies_list
            if a.get("business_data_provenance") == "PRODUCTION_DATA"
        ),
    }

    ml_summary = {
        "trained_models_count": len(active_trained),
        "simulated_models_count": len(sim_models),
        "live_models_count": len(live_models),
        "total_anomalies": len(ml_anomalies_list),
        "high_severity_anomalies": high_sev,
        "medium_severity_anomalies": med_sev,
        "simulated_anomalies": sim_count,
        "live_anomalies": live_count,
    }

    # Phase 3 Lineage & Impact metadata (discover lazily if SQLite tables are still unpopulated)
    lineage_svc = LineageService(cfg)
    lineage_repo = lineage_svc.repo
    if not lineage_repo.list_datasets() or not lineage_repo.list_edges():
        lineage_svc.prepare_static_lineage()
    lineage_svc.impact_analyzer.sync_all_existing_incident_impacts()

    raw_datasets = lineage_repo.list_datasets()
    all_versions = lineage_repo.list_dataset_versions(limit=500)
    latest_ver_by_ds: dict[str, dict[str, Any]] = {}
    latest_valid_by_ds: dict[str, dict[str, Any]] = {}
    for v in all_versions:
        ds_id = str(v["dataset_id"])
        latest_ver_by_ds.setdefault(ds_id, v)
        if v["version_status"] == "VALID" and ds_id not in latest_valid_by_ds:
            latest_valid_by_ds[ds_id] = v

    inventory_rows: list[dict[str, Any]] = []
    for ds in raw_datasets:
        ds_id = str(ds["dataset_id"])
        lv = latest_ver_by_ds.get(ds_id)
        lv_valid = latest_valid_by_ds.get(ds_id)
        inventory_rows.append(
            {
                "Dataset ID": ds_id,
                "Dataset Name": ds["dataset_name"],
                "Storage Layer": ds["storage_layer"],
                "Format": ds["file_format"],
                "Columns": len(ds["detected_columns"]),
                "Rows": ds["row_count"],
                "Schema FP": ds.get("schema_fingerprint") or "-",
                "Last Valid Update (UTC)": (
                    str(lv_valid["created_timestamp"])[:19] if lv_valid else "NEVER"
                ),
                "Latest Version Status": lv["version_status"] if lv else "UNVERSIONED",
                "Provenance": ds["business_data_provenance"],
                "Canonical Path": ds["canonical_path"],
            }
        )

    lineage_graph_data = LineageGraph.from_repository(lineage_repo).export_dict()
    lineage_graph_data["latest_versions_by_ds"] = latest_ver_by_ds

    ai_repo = AIMetadataRepository(cfg.storage.metadata_db)
    ai_status = OllamaClient(cfg.ai_config.ollama).check_status()
    ai_index_summary = ai_repo.get_index_summary()
    ai_investigations_list = ai_repo.list_investigations(limit=100)
    ai_perf_list = ai_repo.list_performance_metrics(limit=100)
    ai_eval_offline = ai_repo.list_evaluation_runs(mode="OFFLINE_DETERMINISTIC", limit=10)
    ai_eval_live = ai_repo.list_evaluation_runs(mode="LIVE_OLLAMA", limit=10)
    ai_ret_cfg = cfg.ai_config.retrieval.model_dump()

    rec_repo = RecoveryMetadataRepository(cfg.storage.metadata_db)
    rec_overview = rec_repo.get_recovery_overview()
    rec_plans = rec_repo.list_plans(limit=100)
    rec_approvals = rec_repo.list_approvals(limit=100)
    rec_executions = rec_repo.list_executions(limit=100)
    rec_artifacts = rec_repo.list_artifacts(limit=100)
    rec_audit = rec_repo.list_audit_events(limit=200)

    streaming_snap = StreamingService(cfg).dashboard_snapshot()

    spark_repo = SparkMetadataRepository(cfg.storage.metadata_db)
    spark_svc = SparkLakehouseService(cfg)
    spark_runs = spark_repo.list_pipeline_runs(limit=50)
    spark_snaps = spark_repo.list_recorded_snapshots(limit=100)
    spark_schemas = spark_repo.list_schema_history(limit=50)
    spark_benches = spark_repo.list_benchmarks(limit=20)
    lakehouse_snap = {
        "runtime": inspect_spark_runtime_status(cfg),
        "recorded_runs": len(spark_runs),
        "recorded_snapshots": len(spark_snaps),
        "runs": spark_runs,
        "snapshots": spark_snaps,
        "schema_history": spark_schemas,
        "benchmarks": spark_benches,
        "latest_benchmark": spark_svc.latest_benchmark_report(),
    }
    lakehouse_streaming_snap = SparkStreamingService(cfg).status()

    return DashboardSnapshot(
        overview=overview,
        latest_pipelines=pd.DataFrame(latest_rows),
        incidents=pd.DataFrame(incident_rows),
        quality_history=pd.DataFrame(quality_rows),
        run_history=pd.DataFrame(run_rows),
        gold_summary=gold_summary,
        gold_daily_revenue=gold_df,
        ml_models=pd.DataFrame(ml_models_list),
        ml_anomalies=pd.DataFrame(ml_anomalies_list),
        ml_evaluations=pd.DataFrame(ml_evals_list),
        ml_summary=ml_summary,
        live_readiness=readiness_df,
        business_completeness=business_completeness,
        excluded_partial_days=excluded_df,
        governance_table=pd.DataFrame(gov_rows),
        governance_warnings=governance_warnings,
        provenance_summary=provenance_summary,
        lineage_datasets=pd.DataFrame(inventory_rows),
        lineage_versions=pd.DataFrame(all_versions),
        lineage_column_mappings=pd.DataFrame(lineage_repo.list_column_mappings()),
        lineage_incident_impacts=pd.DataFrame(lineage_repo.list_incident_impacts(limit=500)),
        lineage_graph_data=lineage_graph_data,
        ai_service_status=ai_status,
        ai_index_summary=ai_index_summary,
        ai_investigations=pd.DataFrame(ai_investigations_list),
        ai_performance_metrics=pd.DataFrame(ai_perf_list),
        ai_eval_offline=ai_eval_offline,
        ai_eval_live=ai_eval_live,
        ai_retrieval_config=ai_ret_cfg,
        recovery_overview=rec_overview,
        recovery_plans=pd.DataFrame(rec_plans),
        recovery_approvals=pd.DataFrame(rec_approvals),
        recovery_executions=pd.DataFrame(rec_executions),
        recovery_artifacts=pd.DataFrame(rec_artifacts),
        recovery_audit_events=pd.DataFrame(rec_audit),
        streaming_snapshot=streaming_snap,
        lakehouse_snapshot=lakehouse_snap,
        lakehouse_streaming_snapshot=lakehouse_streaming_snap,
    )


def get_run_quality_checks(run_id: str, project_root: Path | None = None) -> pd.DataFrame:
    """Fetch all quality check rows belonging to a single run_id."""
    cfg = load_config(project_root)
    repo = MetadataRepository(cfg.storage.metadata_db)
    return pd.DataFrame(repo.list_quality_results(run_id=run_id, limit=100))


def get_lineage_subgraph(
    center_id: str | None = None,
    *,
    mode: str = "full",
    project_root: Path | None = None,
) -> dict[str, Any]:
    """Return filtered lineage nodes and edges for interactive dashboard exploration."""
    cfg = load_config(project_root)
    repo = LineageMetadataRepository(cfg.storage.metadata_db)
    graph = LineageGraph.from_repository(repo)
    return graph.subgraph(center_id, mode=mode)


def compute_dashboard_impact(
    *,
    dataset_id: str | None = None,
    pipeline_name: str | None = None,
    project_root: Path | None = None,
):
    """Run live downstream impact analysis for the dashboard selector."""
    cfg = load_config(project_root)
    repo = LineageMetadataRepository(cfg.storage.metadata_db)
    return ImpactAnalyzer(cfg, repo).analyze(
        dataset_id=dataset_id,
        pipeline_name=pipeline_name,
        persist_snapshot=False,
    )


def trace_dashboard_column(
    *,
    dataset_id: str | None = None,
    column_name: str,
    project_root: Path | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Trace upstream and downstream column transformations for the dashboard."""
    cfg = load_config(project_root)
    repo = LineageMetadataRepository(cfg.storage.metadata_db)
    return ColumnLineageService(cfg, repo).trace_column_lineage(
        dataset_id=dataset_id,
        column_name=column_name,
        direction="both",
    )


def collect_incident_evidence_for_ui(
    incident_id: str,
    project_root: Path | None = None,
) -> list[dict[str, Any]]:
    """Collect read-only operational evidence records for dashboard Evidence Inspector."""
    cfg = load_config(project_root)
    items = IncidentEvidenceCollector(cfg).collect_for_incident(incident_id)
    return [it.model_dump() for it in items]


def run_ai_investigation_for_ui(
    incident_id: str,
    *,
    question: str,
    chat_history: list[dict[str, str]] | None = None,
    project_root: Path | None = None,
    ollama_client: OllamaClient | None = None,
):
    """Execute a read-only local AI investigation for the dashboard."""
    cfg = load_config(project_root)
    inv = IncidentInvestigator(cfg, ollama_client=ollama_client)
    return inv.investigate(incident_id, question=question, chat_history=chat_history)


def get_ai_investigation_detail(
    investigation_id: str,
    project_root: Path | None = None,
) -> dict[str, Any] | None:
    """Load persisted AI investigation detail and evidence rows."""
    cfg = load_config(project_root)
    return AIMetadataRepository(cfg.storage.metadata_db).get_investigation(investigation_id)


def run_rag_evaluation_for_ui(
    *,
    use_live_ollama: bool = False,
    project_root: Path | None = None,
) -> RAGEvaluationSummary:
    """Trigger offline deterministic or optional live Ollama RAG evaluation from dashboard."""
    return evaluate_rag_suite(
        use_live_ollama=use_live_ollama,
        project_root=project_root,
        persist_summary=True,
    )


def get_recovery_advisory_for_ui(
    incident_id: str,
    project_root: Path | None = None,
):
    cfg = load_config(project_root)
    return RecoveryService(cfg).get_ai_advisory(incident_id)


def create_recovery_plan_for_ui(
    *,
    incident_id: str,
    action: str,
    target_dataset_id: str | None = None,
    target_restore_version_id: str | None = None,
    replay_window_start: str | None = None,
    replay_window_end: str | None = None,
    operator_label: str = "dashboard_operator",
    project_root: Path | None = None,
):
    cfg = load_config(project_root)
    return RecoveryService(cfg).create_plan(
        incident_id=incident_id,
        action=action,
        target_dataset_id=target_dataset_id,
        target_restore_version_id=target_restore_version_id,
        replay_window_start=replay_window_start,
        replay_window_end=replay_window_end,
        operator_label=operator_label,
    )


def run_recovery_dry_run_for_ui(
    plan_id: str,
    *,
    operator_label: str = "dashboard_operator",
    project_root: Path | None = None,
):
    cfg = load_config(project_root)
    return RecoveryService(cfg).run_dry_run(plan_id, operator_label=operator_label)


def approve_recovery_plan_for_ui(
    plan_id: str,
    *,
    operator_label: str,
    approval_phrase: str,
    project_root: Path | None = None,
):
    cfg = load_config(project_root)
    return RecoveryService(cfg).approve_plan(
        plan_id, operator_label=operator_label, approval_phrase=approval_phrase
    )


def execute_recovery_plan_for_ui(
    plan_id: str,
    *,
    operator_label: str | None = None,
    project_root: Path | None = None,
):
    cfg = load_config(project_root)
    return RecoveryService(cfg).execute_plan(plan_id, operator_label=operator_label)


def get_recovery_versions_for_ui(dataset_id: str, project_root: Path | None = None) -> list[dict]:
    cfg = load_config(project_root)
    return RecoveryService(cfg).list_dataset_versions(dataset_id)


def get_recovery_execution_detail(
    execution_id: str, project_root: Path | None = None
) -> dict[str, Any] | None:
    cfg = load_config(project_root)
    return RecoveryMetadataRepository(cfg.storage.metadata_db).get_execution(execution_id)


def dispatch_streaming_outbox_for_ui(
    *, batch_size: int = 50, project_root: Path | None = None
):
    cfg = load_config(project_root)
    return StreamingService(cfg).dispatch_outbox(batch_size=batch_size)


def consume_streaming_events_for_ui(
    *,
    group_id: str = "traceguard-observability",
    max_messages: int = 100,
    timeout_seconds: float = 2.0,
    project_root: Path | None = None,
):
    cfg = load_config(project_root)
    return StreamingService(cfg).consume_events(
        group_id=group_id,
        max_messages=max_messages,
        timeout_seconds=timeout_seconds,
    )


def archive_streaming_events_for_ui(
    *, max_records: int = 200, project_root: Path | None = None
) -> dict[str, Any]:
    cfg = load_config(project_root)
    return StreamingService(cfg).archive_events(max_records=max_records)


def simulate_streaming_for_ui(
    *, event_count: int = 25, rate_per_second: int = 50, project_root: Path | None = None
) -> dict[str, Any]:
    cfg = load_config(project_root)
    return StreamingService(cfg).simulate(
        event_count=event_count, rate_per_second=rate_per_second
    )


def replay_streaming_dlq_for_ui(
    dlq_id: str, *, project_root: Path | None = None
) -> str:
    cfg = load_config(project_root)
    return StreamingService(cfg).replay_dlq_entry(dlq_id)


def validate_lakehouse_for_ui(project_root: Path | None = None) -> dict[str, Any]:
    cfg = load_config(project_root)
    return SparkLakehouseService(cfg).validate(stop_after=True)


def run_lakehouse_batch_for_ui(
    *, reconcile_duckdb: bool = True, project_root: Path | None = None
) -> dict[str, Any]:
    cfg = load_config(project_root)
    return SparkLakehouseService(cfg).run_batch(
        reconcile_duckdb=reconcile_duckdb, stop_after=True
    )


def reconcile_lakehouse_for_ui(project_root: Path | None = None) -> dict[str, Any]:
    cfg = load_config(project_root)
    return SparkLakehouseService(cfg).reconcile(stop_after=True)


def time_travel_lakehouse_for_ui(
    table_name: str,
    snapshot_id: str,
    *,
    limit: int = 15,
    project_root: Path | None = None,
) -> dict[str, Any]:
    cfg = load_config(project_root)
    return SparkLakehouseService(cfg).time_travel(
        table_name, snapshot_id, limit=limit, stop_after=True
    )


def evolve_lakehouse_schema_for_ui(
    table_name: str,
    *,
    column_name: str,
    column_type: str = "STRING",
    project_root: Path | None = None,
) -> dict[str, Any]:
    cfg = load_config(project_root)
    return SparkLakehouseService(cfg).evolve_schema(
        table_name, column_name=column_name, column_type=column_type, stop_after=True
    )


def generate_lakehouse_scale_data_for_ui(
    *,
    orders_count: int = 250000,
    seed: int = 42,
    project_root: Path | None = None,
) -> dict[str, Any]:
    cfg = load_config(project_root)
    return SparkLakehouseService(cfg).generate_scale_data(
        orders_count=orders_count, seed=seed
    )


def run_lakehouse_benchmark_for_ui(
    *,
    orders_count: int = 250000,
    seed: int = 42,
    trials: int = 3,
    warmup: int = 1,
    project_root: Path | None = None,
) -> dict[str, Any]:
    cfg = load_config(project_root)
    return SparkLakehouseService(cfg).run_benchmark(
        orders_count=orders_count,
        seed=seed,
        trials=trials,
        warmup=warmup,
        stop_after=True,
    )


def preview_lakehouse_maintenance_for_ui(
    table_name: str, *, project_root: Path | None = None
) -> dict[str, Any]:
    cfg = load_config(project_root)
    return SparkLakehouseService(cfg).maintenance_preview(table_name, stop_after=True)


def validate_spark_streaming_for_ui(project_root: Path | None = None) -> dict[str, Any]:
    cfg = load_config(project_root)
    return SparkStreamingService(cfg).validate(stop_after=True)


def refresh_spark_streaming_tables_for_ui(
    project_root: Path | None = None,
) -> list[dict[str, Any]]:
    cfg = load_config(project_root)
    return SparkStreamingService(cfg).list_streaming_tables(stop_after=True)


def run_spark_streaming_live_test_for_ui(
    *, events: int = 100, project_root: Path | None = None
) -> dict[str, Any]:
    cfg = load_config(project_root)
    return SparkStreamingService(cfg).run_live_integration_test(
        events=events, stop_after=True
    )


def get_system_health_for_ui(
    *, min_free_gb: float = 5.0, project_root: Path | None = None
) -> SystemHealthReport:
    """Collect unified 14-subsystem health checks without starting Spark/Kafka/Ollama."""
    cfg = load_config(project_root)
    return collect_system_health(cfg, min_free_gb_warning=min_free_gb)
