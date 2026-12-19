"""Streamlit Section L — Real-Time Lakehouse Operations (Kafka -> Spark -> Iceberg)."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from traceguard.dashboard.data_service import (
    DashboardSnapshot,
    refresh_spark_streaming_tables_for_ui,
    run_spark_streaming_live_test_for_ui,
    validate_spark_streaming_for_ui,
)


def render_lakehouse_streaming_section(snapshot: DashboardSnapshot) -> None:
    """Render Section L safely from SQLite/checkpoint state without starting Spark/Kafka."""
    st.divider()
    st.header("L. Real-Time Lakehouse Operations (Kafka -> Spark Streaming -> Iceberg)")
    st.caption(
        "Bounded single-machine Spark Structured Streaming consuming TraceGuard's six "
        "operational Kafka KRaft topics (`maxOffsetsPerTrigger=200`, `local[2]`) with "
        "Iceberg MERGE INTO deduplication and 10-minute watermarked event-time metrics."
    )

    ls = snapshot.lakehouse_streaming_snapshot
    runs = ls.get("runs", [])
    batches = ls.get("batches", [])
    metrics_1m = ls.get("metrics_1m", [])
    rejected = ls.get("rejected_recent", [])
    snaps = ls.get("streaming_snapshots", [])
    cp = ls.get("checkpoints", {})
    latest_run = ls.get("latest_run") or {}

    # ------------------------------------------------------------------
    # A. STREAMING RUNTIME
    # ------------------------------------------------------------------
    st.subheader("A. Streaming Runtime")
    broker_state = str(ls.get("broker_connection_state", "OFFLINE"))
    q_status = str(latest_run.get("status") or ("OFFLINE" if broker_state != "ONLINE" else "IDLE"))
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Kafka Broker", broker_state)
    c2.metric("Streaming Query", q_status)
    c3.metric("Connector Ready", "YES" if ls.get("streaming_jars_ready") else "NO")
    c4.metric("Consumer Group", str(ls.get("consumer_group_id", "traceguard-spark-iceberg")))
    c5.metric("Active Topics", len(ls.get("topics", [])))

    if broker_state != "ONLINE":
        st.info(
            "Kafka KRaft broker is OFFLINE; Sections A–K and SQLite streaming telemetry remain "
            "accessible. Start optionally via `traceguard streaming broker start`."
        )

    btn1, btn2, btn3 = st.columns(3)
    if btn1.button("Validate Kafka Streaming Connector", key="lh_str_validate_btn"):
        res = validate_spark_streaming_for_ui()
        if res.get("valid"):
            st.success(
                f"Connector verified ({res.get('spark_version')}, "
                f"tables={len(res.get('streaming_tables', []))})."
            )
        else:
            st.error(res.get("error", "Streaming validation failed."))

    if btn2.button("Inspect Streaming Iceberg Tables", key="lh_str_tables_btn"):
        tbls = refresh_spark_streaming_tables_for_ui()
        st.session_state["lh_str_live_tables"] = tbls
        st.success(f"Loaded live metadata for {len(tbls)} Iceberg streaming tables.")

    if btn3.button("Run Bounded Live Integration Test (100 Events)", key="lh_str_test_btn"):
        if broker_state != "ONLINE":
            st.warning("Kafka broker is OFFLINE. Start broker before running live test.")
        else:
            res = run_spark_streaming_live_test_for_ui(events=100)
            st.success(
                f"Published={res['published_valid_total']}+{res['published_malformed']} bad | "
                f"Run1 accepted={res['run1']['accepted_events']} | "
                f"Run2 accepted={res['run2_restart_recovery']['accepted_events']} | "
                f"Zero duplicates={res['zero_duplicates_verified']}."
            )
            st.rerun()

    st.caption(f"Subscribed topics (DLQ excluded): {', '.join(ls.get('topics', []))}")

    # ------------------------------------------------------------------
    # B. EVENT INGESTION
    # ------------------------------------------------------------------
    st.subheader("B. Event Ingestion")
    total_acc = sum(int(r.get("accepted_events") or 0) for r in runs)
    total_rej = sum(int(r.get("rejected_events") or 0) for r in runs)
    total_dup = sum(int(r.get("duplicate_events") or 0) for r in runs)
    avg_eps = (
        round(
            sum(float(b.get("processed_rows_per_sec") or 0.0) for b in batches) / len(batches), 2
        )
        if batches
        else 0.0
    )
    latest_ev_ts = latest_run.get("ended_timestamp") or latest_run.get("started_timestamp") or "-"
    i1, i2, i3, i4, i5 = st.columns(5)
    i1.metric("Accepted Events", total_acc)
    i2.metric("Rejected Events", total_rej)
    i3.metric("Duplicates Suppressed", total_dup)
    i4.metric("Avg Throughput (ev/s)", avg_eps)
    i5.metric("Latest Run Time", str(latest_ev_ts)[:19])

    mdf = pd.DataFrame(metrics_1m)
    if not mdf.empty:
        col_a, col_b = st.columns(2)
        by_type = mdf.groupby("event_type", as_index=False)["event_count"].sum()
        by_pipe = mdf.groupby("pipeline_name", as_index=False)["event_count"].sum()
        col_a.plotly_chart(
            px.bar(by_type, x="event_type", y="event_count", title="Events by Event Type"),
            use_container_width=True,
        )
        col_b.plotly_chart(
            px.bar(by_pipe, x="pipeline_name", y="event_count", title="Events by Pipeline"),
            use_container_width=True,
        )

    # ------------------------------------------------------------------
    # C. STREAMING PROCESSING
    # ------------------------------------------------------------------
    st.subheader("C. Micro-Batch Streaming Processing")
    batches_df = pd.DataFrame(batches)
    if not batches_df.empty:
        latest_b = batches_df.iloc[0]
        p1, p2, p3, p4, p5 = st.columns(5)
        p1.metric("Latest Batch ID", int(latest_b.get("batch_id") or 0))
        p2.metric("Input Rows", int(latest_b.get("input_rows") or 0))
        p3.metric("Accepted Rows", int(latest_b.get("accepted_rows") or 0))
        p4.metric("Batch Duration (s)", float(latest_b.get("duration_seconds") or 0.0))
        p5.metric("Late Events (Run)", sum(int(b.get("late_rows") or 0) for b in batches))
        show_cols = [
            c
            for c in [
                "batch_id",
                "query_name",
                "input_rows",
                "accepted_rows",
                "rejected_rows",
                "duplicate_rows",
                "late_rows",
                "duration_seconds",
                "processed_rows_per_sec",
                "operational_snapshot_id",
                "committed_timestamp",
            ]
            if c in batches_df.columns
        ]
        st.dataframe(batches_df[show_cols], width="stretch", hide_index=True)
    else:
        st.caption("No Spark Structured Streaming micro-batches committed yet.")

    # ------------------------------------------------------------------
    # D. ICEBERG STREAMING TABLES
    # ------------------------------------------------------------------
    st.subheader("D. Iceberg Streaming Tables & Snapshots")
    live_tables = st.session_state.get("lh_str_live_tables")
    if live_tables:
        st.dataframe(pd.DataFrame(live_tables), width="stretch", hide_index=True)
    snaps_df = pd.DataFrame(snaps)
    if not snaps_df.empty:
        latest_tbls = snaps_df.drop_duplicates(subset=["table_name"])[
            [
                c
                for c in [
                    "table_name",
                    "snapshot_id",
                    "operation",
                    "added_records",
                    "total_records",
                    "total_files",
                    "committed_at",
                ]
                if c in snaps_df.columns
            ]
        ]
        st.dataframe(latest_tbls, width="stretch", hide_index=True)
    else:
        st.caption("No Iceberg streaming snapshots recorded yet.")

    # ------------------------------------------------------------------
    # E. CHECKPOINT MONITORING
    # ------------------------------------------------------------------
    st.subheader("E. Checkpoint Monitoring")
    ev_cp = cp.get("events_query", {})
    m_cp = cp.get("metrics_query", {})
    cp_rows = [
        {
            "Query": "operational_and_rejected_events",
            "Path": ev_cp.get("path"),
            "Exists": ev_cp.get("exists"),
            "Last Offset Batch": ev_cp.get("last_offset_batch_id"),
            "Last Committed Batch": ev_cp.get("last_committed_batch_id"),
            "Consistent": ev_cp.get("checkpoint_consistent"),
        },
        {
            "Query": "pipeline_metrics_1m",
            "Path": m_cp.get("path"),
            "Exists": m_cp.get("exists"),
            "Last Offset Batch": m_cp.get("last_offset_batch_id"),
            "Last Committed Batch": m_cp.get("last_committed_batch_id"),
            "Consistent": m_cp.get("checkpoint_consistent"),
        },
    ]
    st.dataframe(pd.DataFrame(cp_rows), width="stretch", hide_index=True)

    # ------------------------------------------------------------------
    # F. MEMORY MONITORING
    # ------------------------------------------------------------------
    st.subheader("F. Streaming Memory Footprint")
    java_mb = float(latest_run.get("java_rss_mb") or 0.0)
    py_mb = float(latest_run.get("python_rss_mb") or 0.0)
    kafka_mb = latest_run.get("kafka_container_mb")
    total_mb = round(java_mb + py_mb + (float(kafka_mb) if kafka_mb is not None else 0.0), 2)
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Java JVM RSS (MB)", java_mb)
    m2.metric("Python Driver RSS (MB)", py_mb)
    m3.metric("Kafka Container (MB)", kafka_mb if kafka_mb is not None else "OFFLINE / N/A")
    m4.metric("Total Est. Footprint (MB)", total_mb)

    # ------------------------------------------------------------------
    # G. STREAMING ANALYTICS (1-MINUTE EVENT-TIME WINDOWS)
    # ------------------------------------------------------------------
    st.subheader("G. Event-Time Streaming Analytics (1-Minute Watermarked Windows)")
    if not mdf.empty:
        win_cols = [
            c
            for c in [
                "window_start",
                "window_end",
                "pipeline_name",
                "event_type",
                "event_count",
                "failure_count",
                "quality_failure_count",
                "anomaly_count",
                "recovery_success_count",
                "recovery_failure_count",
                "late_event_count",
                "iceberg_snapshot_id",
            ]
            if c in mdf.columns
        ]
        st.dataframe(mdf[win_cols], width="stretch", hide_index=True)
    else:
        st.caption(
            "No finalized 1-minute event-time windows committed yet (windows finalize after "
            "the configured 10-minute event-time watermark advances)."
        )

    # ------------------------------------------------------------------
    # H. REJECTED EVENTS
    # ------------------------------------------------------------------
    st.subheader("H. Rejected Events Quarantine")
    rej_df = pd.DataFrame(rejected)
    if not rej_df.empty:
        rej_cols = [
            c
            for c in [
                "validation_failure_reason",
                "kafka_topic",
                "kafka_partition",
                "kafka_offset",
                "event_id",
                "redacted_message_excerpt",
                "rejection_timestamp",
            ]
            if c in rej_df.columns
        ]
        st.dataframe(rej_df[rej_cols], width="stretch", hide_index=True)
    else:
        st.caption("No rejected Kafka events recorded.")
