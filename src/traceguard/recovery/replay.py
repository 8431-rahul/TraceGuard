"""Controlled isolated replay runner using existing Phase 1 pipelines & quality checks."""

from __future__ import annotations

import shutil
from dataclasses import dataclass, replace
from pathlib import Path

import pandas as pd

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.models import VersionStatus
from traceguard.lineage.service import LineageService, RuntimeInputSpec, RuntimeOutputSpec
from traceguard.metadata.repository import MetadataRepository, PipelineRunRecord
from traceguard.monitoring.logger import get_logger
from traceguard.monitoring.tracker import PipelineMonitor
from traceguard.pipelines.base import PipelineContext
from traceguard.pipelines.runner import build_pipeline_registry
from traceguard.quality.engine import DataQualityEngine
from traceguard.quality.models import CheckStatus
from traceguard.recovery.registry import RecoveryNotSupportedError, ensure_approved_storage_path
from traceguard.storage.parquet_io import read_parquet, write_parquet


@dataclass(frozen=True)
class StagedExecutionOutput:
    """Outputs generated inside isolated recovery staging prior to atomic promotion."""

    run_records: list[PipelineRunRecord]
    staged_targets: list[tuple[str, Path, Path]]  # (dataset_id, staged_file, active_target)
    quarantine_targets: list[tuple[str, Path, Path]]
    version_ids_by_dataset: dict[str, str]
    is_window_replay: bool
    staged_silver_dir: Path | None = None
    failed_run: PipelineRunRecord | None = None


class HistoricalReplayEngine:
    """Executes pipelines deterministically inside isolated staging directories."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.config.storage.ensure_directories()

    def build_staged_config(self, execution_id: str) -> TraceGuardConfig:
        """Create an isolated config pointing Bronze/Silver/Gold/Quarantine to staging."""
        stage_root = ensure_approved_storage_path(
            self.config.storage.recovery_staging_dir / execution_id / "layers",
            self.config,
        )
        staged_storage = replace(
            self.config.storage,
            staging_dir=stage_root / "staging",
            bronze_dir=stage_root / "bronze",
            silver_dir=stage_root / "silver",
            gold_dir=stage_root / "gold",
            quarantine_dir=stage_root / "quarantine",
        )
        staged_storage.ensure_directories()
        return replace(self.config, storage=staged_storage)

    def _prepare_window_csv(
        self,
        *,
        pipeline_name: str,
        raw_csv: Path,
        stage_dir: Path,
        window_start: str | None,
        window_end: str | None,
    ) -> Path:
        if pipeline_name == "customers_ingestion":
            raise RecoveryNotSupportedError(
                "RECOVERY_NOT_SUPPORTED",
                "Partial historical window replay is not supported on 'customers_ingestion'.",
            )
        if pipeline_name != "orders_ingestion":
            return raw_csv

        df = pd.read_csv(raw_csv)
        ts = pd.to_datetime(df["order_timestamp"], errors="coerce", utc=True)
        mask = pd.Series(True, index=df.index)
        if window_start:
            s_dt = pd.to_datetime(window_start, utc=True)
            mask &= ts >= s_dt
        if window_end:
            e_dt = pd.to_datetime(window_end, utc=True)
            mask &= ts <= e_dt
        sliced = df[mask].copy()
        if sliced.empty:
            raise ValueError(
                f"No raw records in replay window [{window_start}, {window_end}] ({raw_csv})."
            )
        out_csv = ensure_approved_storage_path(stage_dir / f"window_{raw_csv.name}", self.config)
        sliced.to_csv(out_csv, index=False)
        return out_csv

    def execute_in_staging(
        self,
        *,
        execution_id: str,
        execution_order: list[str],
        use_immutable_raw: bool = True,
        window_start: str | None = None,
        window_end: str | None = None,
    ) -> StagedExecutionOutput:
        """Run ``execution_order`` inside isolated staging without altering active storage."""
        is_window = bool(window_start or window_end)
        staged_cfg = self.build_staged_config(execution_id)

        # Adjust minimum row count in memory only for windowed orders slices before merge
        if is_window and "orders_ingestion" in execution_order:
            q_orders = staged_cfg.quality_config.datasets["orders"].model_copy(deep=True)
            q_orders.record_count.warning_min = 1
            q_orders.record_count.fail_min = 1
            staged_cfg = replace(
                staged_cfg,
                quality_config=staged_cfg.quality_config.model_copy(
                    update={"datasets": {**staged_cfg.quality_config.datasets, "orders": q_orders}}
                ),
            )

        # Copy non-replayed upstream Silver dependencies read-only into staged silver_dir
        for p_name, p_def in self.config.pipelines_config.pipelines.items():
            if p_name not in execution_order and p_def.silver_file:
                src_silver = self.config.storage.silver_dir / p_def.silver_file
                if src_silver.is_file():
                    shutil.copy2(src_silver, staged_cfg.storage.silver_dir / p_def.silver_file)

        repository = MetadataRepository(staged_cfg.storage.metadata_db)
        repository.upsert_pipeline_definitions(staged_cfg.pipelines_config.pipelines)
        logger = get_logger(staged_cfg.storage.logs_dir)
        monitor = PipelineMonitor(repository, logger)
        quality_engine = DataQualityEngine()
        registry = build_pipeline_registry()
        lineage_svc = LineageService(staged_cfg)
        lineage_svc.prepare_static_lineage()

        source_overrides: dict[str, Path] = {}
        if is_window and "orders_ingestion" in execution_order:
            o_cfg = self.config.pipelines_config.pipelines["orders_ingestion"]
            raw_orders = self.config.storage.raw_dir / (o_cfg.source_file or "orders.csv")
            source_overrides["orders_ingestion"] = self._prepare_window_csv(
                pipeline_name="orders_ingestion",
                raw_csv=raw_orders,
                stage_dir=staged_cfg.storage.staging_dir,
                window_start=window_start,
                window_end=window_end,
            )
        elif use_immutable_raw:
            for p_name in execution_order:
                p_def = self.config.pipelines_config.pipelines[p_name]
                if p_def.source_file:
                    raw_path = self.config.storage.raw_dir / p_def.source_file
                    ensure_approved_storage_path(raw_path, self.config)

        context = PipelineContext(
            config=staged_cfg,
            monitor=monitor,
            quality_engine=quality_engine,
            source_overrides=source_overrides,
            lineage_service=lineage_svc,
        )

        run_records: list[PipelineRunRecord] = []
        failed_run: PipelineRunRecord | None = None
        for p_name in execution_order:
            impl = registry.get(p_name)
            if impl is None:
                raise RecoveryNotSupportedError(
                    "RECOVERY_NOT_SUPPORTED",
                    f"No registered handler for pipeline '{p_name}'.",
                )
            rec = impl.run(context)
            run_records.append(rec)

            # For windowed orders replay, merge clean window rows with non-window Silver orders
            if (
                is_window
                and p_name == "orders_ingestion"
                and rec.execution_status != "FAILED"
                and (staged_cfg.storage.silver_dir / "orders.parquet").is_file()
            ):
                active_silver_orders = self.config.storage.silver_dir / "orders.parquet"
                staged_silver_orders = staged_cfg.storage.silver_dir / "orders.parquet"
                if active_silver_orders.is_file():
                    win_df = read_parquet(staged_silver_orders)
                    prev_df = read_parquet(active_silver_orders)
                    pts = pd.to_datetime(prev_df["order_timestamp"], errors="coerce", utc=True)
                    in_window = pd.Series(True, index=prev_df.index)
                    if window_start:
                        in_window &= pts >= pd.to_datetime(window_start, utc=True)
                    if window_end:
                        in_window &= pts <= pd.to_datetime(window_end, utc=True)
                    outside = prev_df[~in_window]
                    merged = pd.concat([outside, win_df], ignore_index=True).drop_duplicates(
                        subset=["order_id"], keep="last"
                    )
                    write_parquet(merged, staged_silver_orders)

            if rec.execution_status == "FAILED":
                failed_run = rec
                break

        # Collect staged -> active target pairs without touching active files yet
        staged_targets: list[tuple[str, Path, Path]] = []
        quarantine_targets: list[tuple[str, Path, Path]] = []
        for p_name in execution_order:
            if (
                failed_run
                and p_name != failed_run.pipeline_name
                and p_name not in {r.pipeline_name for r in run_records}
            ):
                continue
            p_def = self.config.pipelines_config.pipelines[p_name]
            ds = p_def.dataset_name
            if p_def.bronze_file:
                sf = staged_cfg.storage.bronze_dir / p_def.bronze_file
                if sf.is_file():
                    staged_targets.append(
                        (f"bronze.{ds}", sf, self.config.storage.bronze_dir / p_def.bronze_file)
                    )
            if p_def.silver_file:
                sf = staged_cfg.storage.silver_dir / p_def.silver_file
                if sf.is_file():
                    staged_targets.append(
                        (f"silver.{ds}", sf, self.config.storage.silver_dir / p_def.silver_file)
                    )
            if p_def.gold_file:
                sf = staged_cfg.storage.gold_dir / p_def.gold_file
                if sf.is_file():
                    staged_targets.append(
                        (f"gold.{ds}", sf, self.config.storage.gold_dir / p_def.gold_file)
                    )
            if p_def.quarantine_file:
                qf = staged_cfg.storage.quarantine_dir / p_def.quarantine_file
                if qf.is_file():
                    quarantine_targets.append(
                        (
                            f"quarantine.{ds}",
                            qf,
                            self.config.storage.quarantine_dir / p_def.quarantine_file,
                        )
                    )

        # Map latest generated dataset version IDs per dataset from lineage_repo
        version_ids: dict[str, str] = {}
        run_id_set = {r.run_id for r in run_records}
        for ds_id, _, _ in staged_targets:
            vers = lineage_svc.repo.list_dataset_versions(ds_id, limit=20)
            match_v = next((v for v in vers if v["producing_run_id"] in run_id_set), None)
            if match_v:
                version_ids[ds_id] = str(match_v["dataset_version_id"])

        return StagedExecutionOutput(
            run_records=run_records,
            staged_targets=staged_targets,
            quarantine_targets=quarantine_targets,
            version_ids_by_dataset=version_ids,
            is_window_replay=is_window,
            staged_silver_dir=staged_cfg.storage.silver_dir,
            failed_run=failed_run,
        )

    def revalidate_existing_dataset(self, *, dataset_id: str, file_path: Path) -> dict:
        """Read-only quality re-evaluation over an active Parquet/CSV dataset."""
        ensure_approved_storage_path(file_path, self.config)
        short_name = dataset_id.split(".", 1)[-1]
        if short_name not in self.config.quality_config.datasets:
            raise RecoveryNotSupportedError(
                "RECOVERY_NOT_SUPPORTED",
                f"No quality rules configured for dataset '{dataset_id}'.",
            )
        df = read_parquet(file_path) if file_path.suffix == ".parquet" else pd.read_csv(file_path)
        rules = self.config.quality_config.datasets[short_name]
        report, _, _ = DataQualityEngine().evaluate(df, short_name, rules)
        return {
            "dataset_id": dataset_id,
            "overall_status": report.overall_status.value,
            "total_records": report.total_records,
            "null_percentage": report.null_percentage,
            "duplicate_percentage": report.duplicate_percentage,
            "invalid_records_count": report.invalid_records_count,
            "schema_fingerprint": report.schema_fingerprint,
            "failed_checks": [
                c.check_name for c in report.checks if c.check_status == CheckStatus.FAIL
            ],
        }

    def record_restore_lineage_event(
        self,
        *,
        dataset_id: str,
        restored_path: Path,
        restored_from_version_id: str,
        pipeline_name: str,
    ) -> str:
        """Record a validated lineage dataset version & pipeline event after atomic restore."""
        meta_repo = MetadataRepository(self.config.storage.metadata_db)
        logger = get_logger(self.config.storage.logs_dir)
        monitor = PipelineMonitor(meta_repo, logger)
        lineage_svc = LineageService(self.config)

        df = read_parquet(restored_path)
        short_name = dataset_id.split(".", 1)[-1]
        run = monitor.start_run(
            pipeline_name,
            metadata={
                "recovery_action": "RESTORE_PREVIOUS_VALID_VERSION",
                "restored_from_version_id": restored_from_version_id,
                "target_dataset": dataset_id,
            },
        )
        lrun_id, bctx = lineage_svc.begin_run(
            run,
            inputs=[
                RuntimeInputSpec(
                    dataset_id=dataset_id,
                    path=restored_path,
                    storage_layer=dataset_id.split(".", 1)[0].upper(),
                )
            ],
        )
        rules = self.config.quality_config.datasets.get(short_name)
        if rules is not None:
            q_report, _, _ = DataQualityEngine().evaluate(df, short_name, rules)
            completed = monitor.finish_with_quality_report(
                run,
                q_report,
                records_read=len(df),
                records_written=len(df),
                extra_metadata={"restored_from_version_id": restored_from_version_id},
            )
        else:
            from traceguard.quality.models import QualityReport

            empty_rep = QualityReport(
                dataset_name=short_name,
                schema_fingerprint="",
                total_records=len(df),
                null_percentage=0.0,
                duplicate_percentage=0.0,
                invalid_records_count=0,
                checks=[],
            )
            completed = monitor.finish_with_quality_report(
                run,
                empty_rep,
                records_read=len(df),
                records_written=len(df),
                extra_metadata={"restored_from_version_id": restored_from_version_id},
            )
        versions = lineage_svc.finish_run(
            completed,
            lineage_run_id=lrun_id,
            begin_ctx=bctx,
            outputs=[
                RuntimeOutputSpec(
                    dataset_id=dataset_id,
                    path=restored_path,
                    storage_layer=dataset_id.split(".", 1)[0].upper(),
                    record_count=len(df),
                    version_status=VersionStatus.VALID,
                    business_output=dataset_id.startswith("gold."),
                    notes=f"Restored from verified VALID version {restored_from_version_id}.",
                )
            ],
        )
        return versions[0].dataset_version_id if versions else restored_from_version_id
