"""Gold mart pipeline: joins Silver customers and orders into daily revenue analytics."""

from __future__ import annotations

from traceguard.lineage.models import VersionStatus
from traceguard.lineage.service import LineageService, RuntimeInputSpec, RuntimeOutputSpec
from traceguard.metadata.repository import PipelineRunRecord
from traceguard.pipelines.base import PipelineContext
from traceguard.quality.models import CheckStatus
from traceguard.storage.parquet_io import compute_daily_revenue_mart_duckdb, write_parquet


class DailyRevenueMartPipeline:
    """Computes daily revenue, transaction count, AOV, and active customers in Gold."""

    name = "daily_revenue_mart"

    def run(self, context: PipelineContext) -> PipelineRunRecord:
        cfg = context.config.pipelines_config.pipelines[self.name]
        rules = context.config.quality_config.datasets[cfg.dataset_name]
        storage = context.config.storage
        customers_cfg = context.config.pipelines_config.pipelines["customers_ingestion"]
        orders_cfg = context.config.pipelines_config.pipelines["orders_ingestion"]

        customers_silver = storage.silver_dir / (customers_cfg.silver_file or "customers.parquet")
        orders_silver = storage.silver_dir / (orders_cfg.silver_file or "orders.parquet")

        run = context.monitor.start_run(
            self.name,
            metadata={
                "customers_silver": str(customers_silver),
                "orders_silver": str(orders_silver),
            },
        )
        lineage_svc = context.lineage_service or LineageService(context.config)
        lineage_run_id, begin_ctx = lineage_svc.begin_run(
            run,
            inputs=[
                RuntimeInputSpec(
                    dataset_id="silver.customers",
                    path=customers_silver,
                    storage_layer="SILVER",
                ),
                RuntimeInputSpec(
                    dataset_id="silver.orders",
                    path=orders_silver,
                    storage_layer="SILVER",
                ),
            ],
        )

        gold_path = storage.gold_dir / (cfg.gold_file or "daily_revenue.parquet")

        try:
            mart_df = compute_daily_revenue_mart_duckdb(customers_silver, orders_silver)
            records_read = len(mart_df)

            report, validated_gold_df, _ = context.quality_engine.evaluate(
                mart_df,
                cfg.dataset_name,
                rules,
            )

            records_written = 0
            if report.overall_status != CheckStatus.FAIL:
                write_parquet(validated_gold_df, gold_path)
                records_written = len(validated_gold_df)

            completed = context.monitor.finish_with_quality_report(
                run,
                report,
                records_read=records_read,
                records_written=records_written,
                extra_metadata={
                    "gold_path": str(gold_path) if records_written > 0 else None,
                },
            )
            outputs: list[RuntimeOutputSpec] = []
            if records_written > 0:
                gold_status = (
                    VersionStatus.PARTIAL
                    if report.overall_status == CheckStatus.WARNING
                    else VersionStatus.VALID
                )
                outputs.append(
                    RuntimeOutputSpec(
                        dataset_id=f"gold.{cfg.dataset_name}",
                        path=gold_path,
                        storage_layer="GOLD",
                        record_count=records_written,
                        version_status=gold_status,
                        business_output=True,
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
                evidence={
                    "customers_silver": str(customers_silver),
                    "orders_silver": str(orders_silver),
                    "exception": str(exc),
                },
            )
            lineage_svc.finish_run(
                failed,
                lineage_run_id=lineage_run_id,
                begin_ctx=begin_ctx,
                outputs=[],
            )
            return failed
