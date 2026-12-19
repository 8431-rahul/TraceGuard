"""Lightweight dependency-aware pipeline runner."""

from __future__ import annotations

from collections import deque
from pathlib import Path

from traceguard.chaos_lab.injector import FaultScenario, inject_fault
from traceguard.config.loader import TraceGuardConfig, load_config
from traceguard.config.models import PipelineConfig
from traceguard.lineage.service import LineageService, RuntimeInputSpec
from traceguard.metadata.repository import MetadataRepository, PipelineRunRecord
from traceguard.monitoring.logger import get_logger
from traceguard.monitoring.tracker import PipelineMonitor
from traceguard.pipelines.base import Pipeline, PipelineContext
from traceguard.pipelines.customers_ingestion import CustomersIngestionPipeline
from traceguard.pipelines.daily_revenue_mart import DailyRevenueMartPipeline
from traceguard.pipelines.orders_ingestion import OrdersIngestionPipeline
from traceguard.quality.engine import DataQualityEngine


class DependencyCycleError(ValueError):
    """Raised when configured pipeline dependencies contain a cycle or unknown pipeline."""


def resolve_execution_order(pipelines: dict[str, PipelineConfig]) -> list[str]:
    """Topologically sort pipelines so upstream dependencies always run first."""
    in_degree: dict[str, int] = {}
    dependents: dict[str, list[str]] = {name: [] for name in pipelines}

    for name, cfg in pipelines.items():
        for dep in cfg.depends_on:
            if dep not in pipelines:
                raise DependencyCycleError(
                    f"Pipeline '{name}' depends on unknown pipeline '{dep}'."
                )
            dependents[dep].append(name)
        in_degree[name] = len(cfg.depends_on)

    queue: deque[str] = deque(sorted(name for name, deg in in_degree.items() if deg == 0))
    order: list[str] = []

    while queue:
        current = queue.popleft()
        order.append(current)
        for child in sorted(dependents[current]):
            in_degree[child] -= 1
            if in_degree[child] == 0:
                queue.append(child)

    if len(order) != len(pipelines):
        raise DependencyCycleError("Circular dependency detected in pipeline definitions.")
    return order


def build_pipeline_registry() -> dict[str, Pipeline]:
    """Instantiate the Phase 1 pipeline implementations."""
    pipelines: list[Pipeline] = [
        CustomersIngestionPipeline(),
        OrdersIngestionPipeline(),
        DailyRevenueMartPipeline(),
    ]
    return {p.name: p for p in pipelines}


def run_all_pipelines(
    *,
    config: TraceGuardConfig | None = None,
    project_root: Path | None = None,
    fault: FaultScenario | str | None = None,
    fault_target: str = "orders_ingestion",
    seed: int = 42,
) -> list[PipelineRunRecord]:
    """Execute all configured pipelines in dependency order, optionally injecting a fault."""
    cfg = config or load_config(project_root)
    cfg.storage.ensure_directories()

    repository = MetadataRepository(cfg.storage.metadata_db)
    repository.upsert_pipeline_definitions(cfg.pipelines_config.pipelines)

    logger = get_logger(cfg.storage.logs_dir)
    monitor = PipelineMonitor(repository, logger, config=cfg)
    quality_engine = DataQualityEngine()
    registry = build_pipeline_registry()
    lineage_service = LineageService(cfg)
    lineage_service.prepare_static_lineage()

    source_overrides: dict[str, Path] = {}
    injected_faults: dict[str, str] = {}
    fault_evidence: dict[str, dict[str, object]] = {}

    if fault is not None:
        if fault_target not in cfg.pipelines_config.pipelines:
            raise ValueError(f"Unknown fault target pipeline: {fault_target}")
        target_cfg = cfg.pipelines_config.pipelines[fault_target]
        target_file = target_cfg.source_file or "orders.csv"
        injection = inject_fault(
            fault,
            raw_dir=cfg.storage.raw_dir,
            staging_dir=cfg.storage.staging_dir,
            target_file_name=target_file,
            seed=seed,
        )
        source_overrides[fault_target] = injection.staged_file
        injected_faults[fault_target] = injection.scenario.value
        fault_evidence[fault_target] = {
            "fault_evidence_path": str(injection.evidence_file),
            "fault_details": injection.details,
        }

    context = PipelineContext(
        config=cfg,
        monitor=monitor,
        quality_engine=quality_engine,
        source_overrides=source_overrides,
        injected_faults=injected_faults,
        fault_evidence=fault_evidence,
        lineage_service=lineage_service,
    )

    execution_order = resolve_execution_order(cfg.pipelines_config.pipelines)
    results_by_name: dict[str, PipelineRunRecord] = {}
    ordered_results: list[PipelineRunRecord] = []

    for pipeline_name in execution_order:
        pipeline_cfg = cfg.pipelines_config.pipelines[pipeline_name]
        failed_deps = [
            dep
            for dep in pipeline_cfg.depends_on
            if results_by_name[dep].execution_status not in {"SUCCESS", "WARNING"}
        ]
        if failed_deps:
            blocked_run = monitor.start_run(
                pipeline_name,
                metadata={"blocked_by": failed_deps},
            )
            failed_record = monitor.fail_run(
                blocked_run,
                f"Skipped execution because upstream dependencies failed: {', '.join(failed_deps)}",
                incident_type="DEPENDENCY_BLOCKED",
                severity="HIGH",
                evidence={
                    "failed_upstream": failed_deps,
                    "upstream_run_ids": {dep: results_by_name[dep].run_id for dep in failed_deps},
                },
            )
            declared_pipe = cfg.lineage_config.pipelines.get(pipeline_name)
            blocked_inputs: list[RuntimeInputSpec] = []
            if declared_pipe is not None:
                for ds_in in declared_pipe.inputs:
                    ds_def = cfg.lineage_config.datasets.get(ds_in)
                    if ds_def is not None:
                        blocked_inputs.append(
                            RuntimeInputSpec(
                                dataset_id=ds_in,
                                path=cfg.project_root / ds_def.path,
                                storage_layer=ds_def.storage_layer.value,
                            )
                        )
            lrun_id, bctx = lineage_service.begin_run(blocked_run, inputs=blocked_inputs)
            lineage_service.finish_run(
                failed_record,
                lineage_run_id=lrun_id,
                begin_ctx=bctx,
                outputs=[],
            )
            results_by_name[pipeline_name] = failed_record
            ordered_results.append(failed_record)
            continue

        pipeline_impl = registry.get(pipeline_name)
        if pipeline_impl is None:
            missing_run = monitor.start_run(pipeline_name)
            failed_record = monitor.fail_run(
                missing_run,
                f"No pipeline implementation registered for '{pipeline_name}'.",
                incident_type="CONFIGURATION_ERROR",
                severity="CRITICAL",
            )
            results_by_name[pipeline_name] = failed_record
            ordered_results.append(failed_record)
            continue

        record = pipeline_impl.run(context)
        results_by_name[pipeline_name] = record
        ordered_results.append(record)

    # Refresh downstream incident impact associations once all pipelines in batch finish
    batch_run_ids = {r.run_id for r in ordered_results}
    for inc in repository.list_incidents(limit=100):
        if inc["run_id"] in batch_run_ids:
            lineage_service.impact_analyzer.associate_incident_with_impact(inc)

    return ordered_results
