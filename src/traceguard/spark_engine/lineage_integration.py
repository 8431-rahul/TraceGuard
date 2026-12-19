"""Phase 3 lineage integration for Apache Spark & Apache Iceberg runs.

Registers Iceberg tables using distinct ``iceberg.`` dataset identifiers and
``iceberg://`` canonical URIs so Phase 1/3 local Parquet records remain intact.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.models import (
    EdgeOrigin,
    LineageDatasetRecord,
    LineageDatasetVersionRecord,
    LineageEdgeRecord,
    LineageInputRecord,
    LineageOutputRecord,
    LineagePipelineRunRecord,
    VersionStatus,
)
from traceguard.lineage.registry import normalize_canonical_path
from traceguard.metadata.database import sqlite_connection
from traceguard.metadata.lineage_repository import LineageMetadataRepository


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _edge_id(source_node: str, target_node: str, rel: str) -> str:
    digest = hashlib.sha256(f"{source_node}|{target_node}|{rel}".encode()).hexdigest()[:12]
    return f"edge-{digest}"


class SparkLineageRecorder:
    """Records Spark + Iceberg dataset versions, runs, and graph edges into SQLite lineage."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.repo = LineageMetadataRepository(config.storage.metadata_db)

    def _register_iceberg_dataset(
        self,
        *,
        catalog_name: str,
        namespace: str,
        table_short: str,
        storage_layer: str,
        columns: list[str],
        column_types: dict[str, str],
        row_count: int,
        schema_fingerprint: str | None,
        business_output: bool = False,
    ) -> tuple[str, str]:
        dataset_id = f"iceberg.{catalog_name}.{namespace}.{table_short}"
        canonical = f"iceberg://{catalog_name}/{namespace}/{table_short}"
        existing = self.repo.get_dataset(dataset_id)
        now = _utc_now_iso()
        biz_prov = self.config.anomaly_config.provenance.business_data_provenance.value

        fp = schema_fingerprint or hashlib.sha256(
            json.dumps(sorted(column_types.items())).encode("utf-8")
        ).hexdigest()[:16]

        self.repo.upsert_dataset(
            LineageDatasetRecord(
                dataset_id=dataset_id,
                dataset_name=f"{catalog_name}.{namespace}.{table_short} (iceberg)",
                canonical_path=canonical,
                storage_layer=storage_layer,
                file_format="parquet",
                schema_fingerprint=fp,
                detected_columns=columns,
                column_types=column_types,
                row_count=row_count,
                business_output=business_output,
                business_data_provenance=biz_prov,
                is_declared=True,
                registration_timestamp=(
                    existing["registration_timestamp"] if existing is not None else now
                ),
                last_updated_timestamp=now,
            )
        )
        return dataset_id, canonical

    def _upsert_edge(
        self,
        *,
        source_node_id: str,
        source_node_type: str,
        target_node_id: str,
        target_node_type: str,
        pipeline_name: str,
        relationship_type: str,
        now: str,
    ) -> None:
        self.repo.upsert_edge(
            LineageEdgeRecord(
                edge_id=_edge_id(source_node_id, target_node_id, relationship_type),
                source_node_id=source_node_id,
                source_node_type=source_node_type,
                target_node_id=target_node_id,
                target_node_type=target_node_type,
                pipeline_name=pipeline_name,
                relationship_type=relationship_type,
                origin=EdgeOrigin.OBSERVED,
                first_seen_at=now,
                last_seen_at=now,
            )
        )

    def record_table_snapshot(
        self,
        *,
        catalog_name: str,
        namespace: str,
        table_short: str,
        storage_layer: str,
        pipeline_name: str,
        spark_run_id: str,
        snapshot_id: str | None,
        record_count: int,
        columns: list[str],
        column_types: dict[str, str],
        schema_fingerprint: str | None,
        input_specs: list[dict[str, Any]],
        execution_status: str = "SUCCESS",
        business_output: bool = False,
        notes: str | None = None,
    ) -> dict[str, Any]:
        """Record a single Spark pipeline run, its inputs, Iceberg output version, and edges."""
        now = _utc_now_iso()
        exec_prov = self.config.anomaly_config.provenance.execution_observation_provenance.value
        biz_prov = self.config.anomaly_config.provenance.business_data_provenance.value
        lineage_run_id = f"lrun-spark-{uuid.uuid4().hex[:12]}"

        # Ensure FK integrity for pipeline_definitions -> pipeline_runs -> lineage_* tables
        with sqlite_connection(self.config.storage.metadata_db) as conn:
            conn.execute(
                """
                INSERT INTO pipeline_definitions (
                    pipeline_name, dataset_name, description,
                    depends_on_json, config_json, updated_at
                )
                VALUES (?, ?, ?, '[]', '{}', ?)
                ON CONFLICT(pipeline_name) DO UPDATE SET updated_at = excluded.updated_at
                """,
                (
                    pipeline_name,
                    f"{catalog_name}.{namespace}.{table_short}",
                    f"Apache Spark + Iceberg pipeline -> {catalog_name}.{namespace}.{table_short}",
                    now,
                ),
            )
            conn.execute(
                """
                INSERT OR IGNORE INTO pipeline_runs (
                    run_id, pipeline_name, execution_status, start_timestamp, end_timestamp,
                    execution_duration, records_read, records_written, number_of_invalid_records,
                    duplicate_percentage, null_percentage, schema_fingerprint, execution_metadata
                )
                VALUES (?, ?, ?, ?, ?, 0.0, ?, ?, 0, 0.0, 0.0, ?, ?)
                """,
                (
                    spark_run_id,
                    pipeline_name,
                    execution_status,
                    now,
                    now,
                    record_count,
                    record_count,
                    schema_fingerprint,
                    json.dumps({"engine": "apache_spark", "catalog": catalog_name}),
                ),
            )

        self.repo.upsert_pipeline_run(
            LineagePipelineRunRecord(
                lineage_run_id=lineage_run_id,
                run_id=spark_run_id,
                pipeline_name=pipeline_name,
                execution_status=execution_status,
                execution_start=now,
                execution_end=now,
                execution_provenance=exec_prov,
                business_data_provenance=biz_prov,
                metadata={"engine": "apache_spark", "catalog": catalog_name},
            )
        )

        pipe_node = f"pipeline:{pipeline_name}"
        for spec in input_specs:
            in_ds_id = str(spec["dataset_id"])
            in_path = str(spec["input_path"])
            self.repo.record_input(
                LineageInputRecord(
                    lineage_run_id=lineage_run_id,
                    run_id=spark_run_id,
                    pipeline_name=pipeline_name,
                    dataset_id=in_ds_id,
                    dataset_version_id=spec.get("dataset_version_id"),
                    input_path=in_path,
                    record_count=spec.get("record_count"),
                    schema_fingerprint=spec.get("schema_fingerprint"),
                    is_staged_override=False,
                )
            )
            self._upsert_edge(
                source_node_id=f"dataset:{in_ds_id}",
                source_node_type="DATASET",
                target_node_id=pipe_node,
                target_node_type="PIPELINE",
                pipeline_name=pipeline_name,
                relationship_type="CONSUMES",
                now=now,
            )

        out_ds_id, out_uri = self._register_iceberg_dataset(
            catalog_name=catalog_name,
            namespace=namespace,
            table_short=table_short,
            storage_layer=storage_layer,
            columns=columns,
            column_types=column_types,
            row_count=record_count,
            schema_fingerprint=schema_fingerprint,
            business_output=business_output,
        )

        ver_id = f"ver-spark-{uuid.uuid4().hex[:12]}"
        ver_status = VersionStatus.INVALID if execution_status == "FAILED" else VersionStatus.VALID
        snap_fp = f"iceberg_snapshot:{snapshot_id}" if snapshot_id else "iceberg_snapshot:none"
        note_text = notes or (
            f"Spark + Iceberg snapshot {snapshot_id} for {catalog_name}.{namespace}.{table_short}"
        )

        self.repo.record_dataset_version(
            LineageDatasetVersionRecord(
                dataset_version_id=ver_id,
                dataset_id=out_ds_id,
                producing_pipeline=pipeline_name,
                producing_run_id=spark_run_id,
                lineage_run_id=lineage_run_id,
                created_timestamp=now,
                record_count=record_count,
                schema_fingerprint=schema_fingerprint,
                content_fingerprint=snap_fp,
                version_status=ver_status,
                execution_provenance=exec_prov,
                business_data_provenance=biz_prov,
                file_path=out_uri,
                notes=note_text,
            )
        )
        self.repo.record_output(
            LineageOutputRecord(
                lineage_run_id=lineage_run_id,
                run_id=spark_run_id,
                pipeline_name=pipeline_name,
                dataset_id=out_ds_id,
                dataset_version_id=ver_id,
                output_path=out_uri,
                record_count=record_count,
                schema_fingerprint=schema_fingerprint,
                version_status=ver_status,
            )
        )
        self._upsert_edge(
            source_node_id=pipe_node,
            source_node_type="PIPELINE",
            target_node_id=f"dataset:{out_ds_id}",
            target_node_type="DATASET",
            pipeline_name=pipeline_name,
            relationship_type="PRODUCES",
            now=now,
        )
        return {
            "lineage_run_id": lineage_run_id,
            "dataset_id": out_ds_id,
            "canonical_path": out_uri,
            "dataset_version_id": ver_id,
            "snapshot_id": snapshot_id,
        }

    def record_batch_lineage(
        self,
        *,
        spark: Any,
        catalog_name: str,
        customers_result: dict[str, Any],
        orders_result: dict[str, Any],
        gold_result: dict[str, Any],
        customers_csv: Path | None = None,
        orders_csv: Path | None = None,
    ) -> list[dict[str, Any]]:
        """Register Bronze/Silver/Gold Spark + Iceberg runs & versions into Phase 3 lineage."""
        cust_csv = customers_csv or (self.config.storage.raw_dir / "customers.csv")
        ord_csv = orders_csv or (self.config.storage.raw_dir / "orders.csv")
        raw_cust_path = normalize_canonical_path(cust_csv, self.config.project_root)
        raw_ord_path = normalize_canonical_path(ord_csv, self.config.project_root)

        recorded: list[dict[str, Any]] = []

        def _table_schema(table_fqn: str) -> tuple[list[str], dict[str, str], str]:
            df = spark.table(table_fqn)
            cols = [f.name for f in df.schema.fields]
            types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
            fp = hashlib.sha256(
                json.dumps([(c, types[c]) for c in cols]).encode("utf-8")
            ).hexdigest()[:16]
            return cols, types, fp

        # Bronze & Silver customers
        b_cust_cols, b_cust_types, b_cust_fp = _table_schema(customers_result["bronze_table"])
        s_cust_cols, s_cust_types, s_cust_fp = _table_schema(customers_result["silver_table"])
        b_cust_ds_id, b_cust_uri = self._register_iceberg_dataset(
            catalog_name=catalog_name,
            namespace="bronze",
            table_short="customers",
            storage_layer="BRONZE",
            columns=b_cust_cols,
            column_types=b_cust_types,
            row_count=int(customers_result.get("bronze_count", 0)),
            schema_fingerprint=b_cust_fp,
        )
        recorded.append(
            self.record_table_snapshot(
                catalog_name=catalog_name,
                namespace="silver",
                table_short="customers",
                storage_layer="SILVER",
                pipeline_name="spark_customers_ingestion",
                spark_run_id=str(customers_result["spark_run_id"]),
                snapshot_id=customers_result.get("silver_snapshot_id"),
                record_count=int(customers_result.get("silver_count", 0)),
                columns=s_cust_cols,
                column_types=s_cust_types,
                schema_fingerprint=s_cust_fp,
                input_specs=[
                    {"dataset_id": "raw.customers", "input_path": raw_cust_path},
                    {
                        "dataset_id": b_cust_ds_id,
                        "input_path": b_cust_uri,
                        "record_count": int(customers_result.get("bronze_count", 0)),
                        "schema_fingerprint": b_cust_fp,
                    },
                ],
                execution_status=str(customers_result.get("status", "SUCCESS")),
            )
        )

        # Bronze & Silver orders
        b_ord_cols, b_ord_types, b_ord_fp = _table_schema(orders_result["bronze_table"])
        s_ord_cols, s_ord_types, s_ord_fp = _table_schema(orders_result["silver_table"])
        b_ord_ds_id, b_ord_uri = self._register_iceberg_dataset(
            catalog_name=catalog_name,
            namespace="bronze",
            table_short="orders",
            storage_layer="BRONZE",
            columns=b_ord_cols,
            column_types=b_ord_types,
            row_count=int(orders_result.get("bronze_count", 0)),
            schema_fingerprint=b_ord_fp,
        )
        recorded.append(
            self.record_table_snapshot(
                catalog_name=catalog_name,
                namespace="silver",
                table_short="orders",
                storage_layer="SILVER",
                pipeline_name="spark_orders_ingestion",
                spark_run_id=str(orders_result["spark_run_id"]),
                snapshot_id=orders_result.get("silver_snapshot_id"),
                record_count=int(orders_result.get("silver_count", 0)),
                columns=s_ord_cols,
                column_types=s_ord_types,
                schema_fingerprint=s_ord_fp,
                input_specs=[
                    {"dataset_id": "raw.orders", "input_path": raw_ord_path},
                    {
                        "dataset_id": b_ord_ds_id,
                        "input_path": b_ord_uri,
                        "record_count": int(orders_result.get("bronze_count", 0)),
                        "schema_fingerprint": b_ord_fp,
                    },
                ],
                execution_status=str(orders_result.get("status", "SUCCESS")),
            )
        )

        # Gold daily revenue mart
        g_cols, g_types, g_fp = _table_schema(gold_result["gold_table"])
        recorded.append(
            self.record_table_snapshot(
                catalog_name=catalog_name,
                namespace="gold",
                table_short="daily_revenue",
                storage_layer="GOLD",
                pipeline_name="spark_daily_revenue_mart",
                spark_run_id=str(gold_result["spark_run_id"]),
                snapshot_id=gold_result.get("gold_snapshot_id"),
                record_count=int(gold_result.get("gold_count", 0)),
                columns=g_cols,
                column_types=g_types,
                schema_fingerprint=g_fp,
                input_specs=[
                    {
                        "dataset_id": f"iceberg.{catalog_name}.silver.customers",
                        "input_path": f"iceberg://{catalog_name}/silver/customers",
                        "record_count": int(customers_result.get("silver_count", 0)),
                        "schema_fingerprint": s_cust_fp,
                    },
                    {
                        "dataset_id": f"iceberg.{catalog_name}.silver.orders",
                        "input_path": f"iceberg://{catalog_name}/silver/orders",
                        "record_count": int(orders_result.get("silver_count", 0)),
                        "schema_fingerprint": s_ord_fp,
                    },
                ],
                execution_status=str(gold_result.get("status", "SUCCESS")),
                business_output=True,
            )
        )
        return recorded
