"""Apache Iceberg HadoopCatalog DDL, namespaces, tables, & metadata inspection."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from pyspark.sql import SparkSession

from traceguard.config.loader import TraceGuardConfig
from traceguard.spark_engine.config import (
    ICEBERG_TABLES,
    STREAMING_ICEBERG_TABLES,
    validate_spark_identifier,
)


def _uri_to_local_path(location_uri: str) -> Path:
    parsed = urlparse(location_uri)
    if parsed.scheme == "file":
        raw_path = unquote(parsed.path)
        if len(raw_path) >= 3 and raw_path[0] == "/" and raw_path[2] == ":":
            raw_path = raw_path[1:]
        return Path(raw_path)
    return Path(location_uri)


class IcebergCatalogManager:
    """Manages namespaces, Phase 7A Bronze/Silver/Gold/Streaming Iceberg tables, & metadata."""

    def __init__(self, spark: SparkSession, config: TraceGuardConfig) -> None:
        self.spark = spark
        self.config = config
        self.catalog = validate_spark_identifier(
            config.spark_config.iceberg.catalog_name, allow_dotted=False, max_parts=1
        )

    def ensure_namespaces(self) -> list[str]:
        """Create configured Bronze, Silver, Gold, & Streaming namespaces idempotently."""
        created: list[str] = []
        for ns in self.config.spark_config.iceberg.namespaces:
            safe_ns = validate_spark_identifier(ns, allow_dotted=False, max_parts=1)
            self.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {self.catalog}.{safe_ns}")
            created.append(f"{self.catalog}.{safe_ns}")
        return created

    def list_namespaces(self) -> list[str]:
        rows = self.spark.sql(f"SHOW NAMESPACES IN {self.catalog}").collect()
        return sorted(str(r[0]) for r in rows)

    def ensure_core_tables(self) -> list[str]:
        """Create the initial Bronze, Silver, Gold, & reserved Streaming Iceberg tables."""
        self.ensure_namespaces()
        cat = self.catalog

        # BRONZE (source-preserving raw schemas)
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {cat}.bronze.customers (
                customer_id STRING,
                customer_name STRING,
                email STRING,
                city STRING,
                registration_date STRING,
                customer_segment STRING,
                execution_provenance STRING,
                business_data_provenance STRING,
                ingested_at TIMESTAMP
            ) USING iceberg
            """
        )
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {cat}.bronze.orders (
                order_id STRING,
                customer_id STRING,
                transaction_amount DOUBLE,
                order_status STRING,
                payment_method STRING,
                order_timestamp STRING,
                merchant_id STRING,
                execution_provenance STRING,
                business_data_provenance STRING,
                ingested_at TIMESTAMP
            ) USING iceberg
            """
        )

        # SILVER (type-standardized, cleaned, deduplicated)
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {cat}.silver.customers (
                customer_id STRING,
                customer_name STRING,
                email STRING,
                city STRING,
                registration_date TIMESTAMP,
                customer_segment STRING
            ) USING iceberg
            """
        )
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {cat}.silver.orders (
                order_id STRING,
                customer_id STRING,
                transaction_amount DOUBLE,
                order_status STRING,
                payment_method STRING,
                order_timestamp TIMESTAMP,
                merchant_id STRING
            ) USING iceberg
            PARTITIONED BY (months(order_timestamp))
            """
        )

        # GOLD (matches Phase 1 compute_daily_revenue_mart_duckdb schema; monthly partitioning)
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {cat}.gold.daily_revenue (
                order_date DATE,
                transaction_count BIGINT,
                daily_revenue DOUBLE,
                average_order_value DOUBLE,
                total_customers BIGINT
            ) USING iceberg
            PARTITIONED BY (months(order_date))
            """
        )

        # STREAMING NAMESPACE (reserved metadata-only structure preserved untouched)
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {cat}.streaming.pipeline_events (
                event_id STRING,
                event_type STRING,
                event_version STRING,
                pipeline_name STRING,
                event_timestamp TIMESTAMP,
                execution_provenance STRING,
                business_data_provenance STRING,
                payload_json STRING
            ) USING iceberg
            """
        )
        self.ensure_streaming_tables()
        return [spec["fqn"] for spec in ICEBERG_TABLES.values()]

    def ensure_streaming_tables(self) -> list[str]:
        """Create Phase 7B Kafka -> Spark -> Iceberg streaming tables cleanly."""
        self.ensure_namespaces()
        cat = self.catalog
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {cat}.streaming.operational_events (
                event_id STRING,
                event_type STRING,
                event_version STRING,
                event_timestamp TIMESTAMP,
                event_date DATE,
                event_source STRING,
                traceguard_run_id STRING,
                pipeline_name STRING,
                incident_id STRING,
                dataset_id STRING,
                execution_provenance STRING,
                business_data_provenance STRING,
                correlation_id STRING,
                payload_json STRING,
                kafka_topic STRING,
                kafka_partition INT,
                kafka_offset BIGINT,
                kafka_timestamp TIMESTAMP,
                ingestion_timestamp TIMESTAMP,
                processing_timestamp TIMESTAMP,
                stream_batch_id BIGINT,
                schema_validation_status STRING,
                is_late_event BOOLEAN
            ) USING iceberg
            PARTITIONED BY (event_date)
            """
        )
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {cat}.streaming.rejected_events (
                rejection_id STRING,
                kafka_topic STRING,
                kafka_partition INT,
                kafka_offset BIGINT,
                kafka_timestamp TIMESTAMP,
                event_id STRING,
                event_version STRING,
                validation_failure_reason STRING,
                redacted_message_excerpt STRING,
                rejection_timestamp TIMESTAMP,
                processing_timestamp TIMESTAMP,
                stream_batch_id BIGINT
            ) USING iceberg
            PARTITIONED BY (days(rejection_timestamp))
            """
        )
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {cat}.streaming.pipeline_metrics_1m (
                window_start TIMESTAMP,
                window_end TIMESTAMP,
                pipeline_name STRING,
                event_type STRING,
                event_count BIGINT,
                failure_count BIGINT,
                quality_failure_count BIGINT,
                anomaly_count BIGINT,
                recovery_success_count BIGINT,
                recovery_failure_count BIGINT,
                late_event_count BIGINT,
                processing_timestamp TIMESTAMP
            ) USING iceberg
            PARTITIONED BY (days(window_start))
            """
        )
        return [spec["fqn"] for spec in STREAMING_ICEBERG_TABLES.values()]

    def list_tables(self) -> list[dict[str, Any]]:
        """List all namespaces and tables with storage stats & current snapshot details."""
        out: list[dict[str, Any]] = []
        for ns in self.list_namespaces():
            t_rows = self.spark.sql(f"SHOW TABLES IN {self.catalog}.{ns}").collect()
            for r in t_rows:
                t_name = str(r["tableName"])
                fqn = f"{self.catalog}.{ns}.{t_name}"
                out.append(self.inspect_table_metadata(fqn))
        return sorted(out, key=lambda x: x["table_name"])

    def table_exists(self, table_fqn: str) -> bool:
        try:
            self.spark.table(table_fqn)
            return True
        except Exception:
            return False

    def inspect_table_metadata(self, table_fqn: str) -> dict[str, Any]:
        """Retrieve schema, partition transforms, file counts, manifest stats, & snapshots."""
        safe_table = validate_spark_identifier(table_fqn, allow_dotted=True, max_parts=3)
        df = self.spark.table(safe_table)
        schema_fields = [
            {"name": f.name, "type": f.dataType.simpleString(), "nullable": f.nullable}
            for f in df.schema.fields
        ]
        desc_rows = self.spark.sql(f"DESCRIBE TABLE EXTENDED {safe_table}").collect()
        location = ""
        partition_cols: list[str] = []
        in_part_section = False
        for dr in desc_rows:
            col_name = str(dr["col_name"] or "").strip()
            data_type = str(dr["data_type"] or "").strip()
            if col_name == "# Partition Information":
                in_part_section = True
                continue
            if in_part_section:
                if col_name.startswith("#") or not col_name:
                    in_part_section = False
                elif col_name != "col_name":
                    partition_cols.append(f"{col_name} ({data_type})" if data_type else col_name)
            if col_name == "Location":
                location = data_type

        files_rows = self.spark.sql(
            f"SELECT file_path, file_size_in_bytes, record_count FROM {safe_table}.files"
        ).collect()
        file_count = len(files_rows)
        total_size_bytes = sum(int(fr["file_size_in_bytes"] or 0) for fr in files_rows)
        total_file_records = sum(int(fr["record_count"] or 0) for fr in files_rows)
        avg_file_kb = round((total_size_bytes / 1024.0) / file_count, 2) if file_count else 0.0

        manifests_rows = self.spark.sql(
            f"SELECT path, length, added_data_files_count, existing_data_files_count "
            f"FROM {safe_table}.manifests"
        ).collect()
        snaps_rows = self.spark.sql(
            f"SELECT snapshot_id, parent_id, committed_at, operation "
            f"FROM {safe_table}.snapshots ORDER BY committed_at DESC"
        ).collect()
        current_snap_id = str(snaps_rows[0]["snapshot_id"]) if snaps_rows else None

        return {
            "table_name": table_fqn,
            "namespace": table_fqn.split(".")[1] if table_fqn.count(".") >= 2 else "",
            "location": location,
            "local_path": str(_uri_to_local_path(location)) if location else "",
            "columns": schema_fields,
            "column_count": len(schema_fields),
            "partitioning": partition_cols,
            "data_file_count": file_count,
            "manifest_count": len(manifests_rows),
            "snapshot_count": len(snaps_rows),
            "current_snapshot_id": current_snap_id,
            "record_count": total_file_records,
            "total_size_bytes": total_size_bytes,
            "total_size_kb": round(total_size_bytes / 1024.0, 2),
            "avg_file_size_kb": avg_file_kb,
            "small_files_note": (
                "Small local file footprint normal for local[2] test scale."
                if file_count > 0 and avg_file_kb < 1024.0
                else "Healthy file sizing."
            ),
        }
