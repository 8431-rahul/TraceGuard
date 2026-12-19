"""Idempotent Apache Iceberg streaming sinks via foreachBatch + MERGE INTO."""

from __future__ import annotations

from typing import Any

import pandas as pd
from pyspark.sql import DataFrame, SparkSession

from traceguard.config.loader import TraceGuardConfig
from traceguard.spark_engine.streaming_schema import (
    OPERATIONAL_EVENT_SPARK_SCHEMA,
    REJECTED_EVENT_SPARK_SCHEMA,
)


def _latest_snapshot_id(spark: SparkSession, table_fqn: str) -> str | None:
    rows = spark.sql(
        f"SELECT snapshot_id FROM {table_fqn}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).collect()
    return str(rows[0]["snapshot_id"]) if rows else None


class StreamingIcebergWriter:
    """Commits micro-batches idempotently into Iceberg operational, rejected, & metrics tables."""

    def __init__(self, spark: SparkSession, config: TraceGuardConfig) -> None:
        self.spark = spark
        self.config = config
        cat = config.spark_config.iceberg.catalog_name
        st = config.spark_config.streaming
        self.operational_table = f"{cat}.{st.operational_events_table}"
        self.rejected_table = f"{cat}.{st.rejected_events_table}"
        self.metrics_table = f"{cat}.{st.pipeline_metrics_1m_table}"

    def merge_operational_events(
        self,
        accepted_rows: list[dict[str, Any]],
        *,
        batch_id: int,
    ) -> dict[str, Any]:
        """Idempotently merge accepted events by ``event_id`` without duplicating commits."""
        if not accepted_rows:
            return {
                "attempted": 0,
                "inserted": 0,
                "cross_batch_duplicates": 0,
                "snapshot_id": None,
            }

        stage_df = self.spark.createDataFrame(
            pd.DataFrame(accepted_rows), schema=OPERATIONAL_EVENT_SPARK_SCHEMA
        )
        view_name = f"_tg_stage_op_{abs(int(batch_id))}"
        stage_df.createOrReplaceTempView(view_name)

        # Count pre-existing event_ids so cross-batch replay duplicates are measured honestly
        existing_cnt = int(
            self.spark.sql(
                f"""
                SELECT COUNT(*) AS cnt
                FROM {self.operational_table} t
                INNER JOIN {view_name} s ON t.event_id = s.event_id
                """
            ).collect()[0]["cnt"]
        )

        self.spark.sql(
            f"""
            MERGE INTO {self.operational_table} AS t
            USING {view_name} AS s
            ON t.event_id = s.event_id
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        self.spark.sql(f"REFRESH TABLE {self.operational_table}")
        attempted = len(accepted_rows)
        inserted = max(attempted - existing_cnt, 0)
        snap_id = _latest_snapshot_id(self.spark, self.operational_table)
        return {
            "attempted": attempted,
            "inserted": inserted,
            "cross_batch_duplicates": existing_cnt,
            "snapshot_id": snap_id,
        }

    def merge_rejected_events(
        self,
        rejected_rows: list[dict[str, Any]],
        *,
        batch_id: int,
    ) -> dict[str, Any]:
        """Idempotently merge rejected events keyed on Kafka (topic, partition, offset)."""
        if not rejected_rows:
            return {"attempted": 0, "inserted": 0, "snapshot_id": None}

        stage_df = self.spark.createDataFrame(
            pd.DataFrame(rejected_rows), schema=REJECTED_EVENT_SPARK_SCHEMA
        )
        view_name = f"_tg_stage_rej_{abs(int(batch_id))}"
        stage_df.createOrReplaceTempView(view_name)

        existing_cnt = int(
            self.spark.sql(
                f"""
                SELECT COUNT(*) AS cnt
                FROM {self.rejected_table} t
                INNER JOIN {view_name} s
                    ON t.kafka_topic = s.kafka_topic
                    AND t.kafka_partition = s.kafka_partition
                    AND t.kafka_offset = s.kafka_offset
                """
            ).collect()[0]["cnt"]
        )

        self.spark.sql(
            f"""
            MERGE INTO {self.rejected_table} AS t
            USING {view_name} AS s
            ON t.kafka_topic = s.kafka_topic
               AND t.kafka_partition = s.kafka_partition
               AND t.kafka_offset = s.kafka_offset
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        self.spark.sql(f"REFRESH TABLE {self.rejected_table}")
        attempted = len(rejected_rows)
        snap_id = _latest_snapshot_id(self.spark, self.rejected_table)
        return {
            "attempted": attempted,
            "inserted": max(attempted - existing_cnt, 0),
            "snapshot_id": snap_id,
        }

    def merge_window_metrics_df(
        self,
        metrics_df: DataFrame,
        *,
        batch_id: int,
    ) -> dict[str, Any]:
        """Persist finalized 1-minute event-time window aggregations idempotently."""
        rows = metrics_df.collect()
        if not rows:
            return {"rows_written": 0, "snapshot_id": None, "rows": []}

        # Materialize in metrics_df.sparkSession (cloning isolation keeps local temp views scoped)
        target_spark = metrics_df.sparkSession
        materialized = target_spark.createDataFrame(
            pd.DataFrame([r.asDict(recursive=True) for r in rows]),
            schema=metrics_df.schema,
        )
        view_name = f"_tg_stage_metrics_{abs(int(batch_id))}"
        materialized.createOrReplaceTempView(view_name)

        target_spark.sql(
            f"""
            MERGE INTO {self.metrics_table} AS t
            USING {view_name} AS s
            ON t.window_start = s.window_start
               AND t.window_end = s.window_end
               AND t.pipeline_name = s.pipeline_name
               AND t.event_type = s.event_type
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        snap_id = _latest_snapshot_id(target_spark, self.metrics_table)
        if target_spark is not self.spark:
            self.spark.sql(f"REFRESH TABLE {self.metrics_table}")
        return {
            "rows_written": len(rows),
            "snapshot_id": snap_id,
            "rows": [r.asDict(recursive=True) for r in rows],
        }
