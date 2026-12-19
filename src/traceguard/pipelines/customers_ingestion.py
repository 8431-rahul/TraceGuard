"""Customers ingestion pipeline: Raw CSV -> Bronze -> Quality & Quarantine -> Silver."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from traceguard.lineage.models import VersionStatus
from traceguard.lineage.service import LineageService, RuntimeInputSpec, RuntimeOutputSpec
from traceguard.metadata.repository import PipelineRunRecord
from traceguard.pipelines.base import PipelineContext, sanitize_for_bronze_parquet
from traceguard.quality.engine import compute_schema_fingerprint
from traceguard.quality.models import CheckStatus
from traceguard.storage.parquet_io import write_parquet


class CustomersIngestionPipeline:
    """Ingests raw customer records into Bronze and validated Silver Parquet."""

    name = "customers_ingestion"

    def run(self, context: PipelineContext) -> PipelineRunRecord:
        cfg = context.config.pipelines_config.pipelines[self.name]
        rules = context.config.quality_config.datasets[cfg.dataset_name]
        storage = context.config.storage
        injected_fault = context.injected_faults.get(self.name)
        evidence_meta = context.fault_evidence.get(self.name, {})

        source_path: Path = context.source_overrides.get(
            self.name,
            storage.raw_dir / (cfg.source_file or "customers.csv"),
        )
        run = context.monitor.start_run(
            self.name,
            injected_fault=injected_fault,
            metadata={"source_path": str(source_path), **evidence_meta},
        )
        lineage_svc = context.lineage_service or LineageService(context.config)
        lineage_run_id, begin_ctx = lineage_svc.begin_run(
            run,
            inputs=[
                RuntimeInputSpec(
                    dataset_id=f"raw.{cfg.dataset_name}",
                    path=source_path,
                    storage_layer="RAW",
                    is_staged_override=self.name in context.source_overrides,
                )
            ],
        )

        bronze_written = False
        quarantine_written = 0
        bronze_path = storage.bronze_dir / (cfg.bronze_file or "customers.parquet")
        quarantine_path = storage.quarantine_dir / (
            cfg.quarantine_file or "customers_quarantine.parquet"
        )
        silver_path = storage.silver_dir / (cfg.silver_file or "customers.parquet")

        try:
            if not source_path.is_file():
                raise FileNotFoundError(f"Input file not found: {source_path}")

            raw_df = pd.read_csv(source_path)
            records_read = len(raw_df)

            write_parquet(sanitize_for_bronze_parquet(raw_df), bronze_path)
            bronze_written = True

            report, silver_df, quarantine_df = context.quality_engine.evaluate(
                raw_df,
                cfg.dataset_name,
                rules,
            )

            if not quarantine_df.empty:
                write_parquet(sanitize_for_bronze_parquet(quarantine_df), quarantine_path)
                quarantine_written = len(quarantine_df)

            records_written = 0
            if report.overall_status != CheckStatus.FAIL:
                write_parquet(silver_df, silver_path)
                records_written = len(silver_df)

            completed = context.monitor.finish_with_quality_report(
                run,
                report,
                records_read=records_read,
                records_written=records_written,
                extra_metadata={
                    "bronze_path": str(bronze_path),
                    "silver_path": str(silver_path) if records_written > 0 else None,
                    "quarantine_path": str(quarantine_path) if not quarantine_df.empty else None,
                },
            )
            outputs: list[RuntimeOutputSpec] = []
            if bronze_written:
                outputs.append(
                    RuntimeOutputSpec(
                        dataset_id=f"bronze.{cfg.dataset_name}",
                        path=bronze_path,
                        storage_layer="BRONZE",
                        record_count=records_read,
                        version_status=(
                            VersionStatus.INVALID
                            if completed.execution_status == "FAILED"
                            else VersionStatus.VALID
                        ),
                        notes=completed.error_message,
                    )
                )
            if quarantine_written > 0:
                outputs.append(
                    RuntimeOutputSpec(
                        dataset_id=f"quarantine.{cfg.dataset_name}",
                        path=quarantine_path,
                        storage_layer="QUARANTINE",
                        record_count=quarantine_written,
                        version_status=VersionStatus.QUARANTINED,
                        relationship_type="QUARANTINES",
                    )
                )
            if records_written > 0:
                silver_status = (
                    VersionStatus.PARTIAL
                    if report.overall_status == CheckStatus.WARNING
                    else VersionStatus.VALID
                )
                outputs.append(
                    RuntimeOutputSpec(
                        dataset_id=f"silver.{cfg.dataset_name}",
                        path=silver_path,
                        storage_layer="SILVER",
                        record_count=records_written,
                        version_status=silver_status,
                        notes=completed.error_message,
                    )
                )
            lineage_svc.finish_run(
                completed,
                lineage_run_id=lineage_run_id,
                begin_ctx=begin_ctx,
                outputs=outputs,
            )
            return completed
        except Exception as exc:
            failed = context.monitor.fail_run(
                run,
                str(exc),
                incident_type="EXECUTION_FAILURE",
                severity="CRITICAL",
                schema_fingerprint=compute_schema_fingerprint(pd.DataFrame()),
                evidence={"source_path": str(source_path), "exception": str(exc)},
            )
            lineage_svc.finish_run(
                failed,
                lineage_run_id=lineage_run_id,
                begin_ctx=begin_ctx,
                outputs=[],
            )
            return failed
