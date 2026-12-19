"""Streamlit Section J — Real-Time Streaming Operations (Phase 6, Kafka KRaft + Outbox)."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from traceguard.dashboard.data_service import (
    DashboardSnapshot,
    archive_streaming_events_for_ui,
    consume_streaming_events_for_ui,
    dispatch_streaming_outbox_for_ui,
    replay_streaming_dlq_for_ui,
    simulate_streaming_for_ui,
)


def render_streaming_section(snapshot: DashboardSnapshot) -> None:
    """Render Section J — Real-Time Streaming Operations cleanly even if Kafka is offline."""
    st.divider()
    st.header("J. Real-Time Streaming Operations (Kafka KRaft & SQLite Outbox)")
    st.caption(
        "SQLite remains the authoritative operational metadata store with a transactional outbox "
        "guaranteeing at-least-once delivery + idempotent SQLite deduplication when Kafka runs. "
        "Monitoring windows are observational only and never trigger recovery automatically."
    )

    ss = snapshot.streaming_snapshot
    broker = ss.get("broker_status", {})
    outbox_sum = ss.get("outbox_summary", {})

    # A. STREAMING STATUS
    st.subheader("A. Streaming Status & Broker Diagnostics")
    conn_state = str(broker.get("connection_state", "OFFLINE"))
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Kafka Broker", conn_state)
    c2.metric("Outbox Pending", int(outbox_sum.get("pending", 0)))
    c3.metric("Outbox Published", int(outbox_sum.get("published", 0)))
    c4.metric("DLQ Entries", int(ss.get("dlq_count", 0)))
    c5.metric("Avg Event Latency (ms)", float(ss.get("avg_latency_ms", 0.0)))

    if conn_state != "ONLINE":
        st.info(
            f"{broker.get('message', 'Local Kafka KRaft broker is OFFLINE.')} "
            "Batch pipelines, SQLite outbox buffering, and Parquet archive inspection continue "
            "functioning normally without a running broker."
        )
    else:
        st.success(
            f"{broker.get('message', 'Connected')} "
            f"(Bootstrap: `{broker.get('bootstrap_servers', '127.0.0.1:9092')}`)"
        )

    topics = ss.get("topics", [])
    if topics:
        st.dataframe(pd.DataFrame(topics), width="stretch", hide_index=True)

    # Interactive Local Streaming Controls
    ctrl1, ctrl2, ctrl3, ctrl4 = st.columns(4)
    if ctrl1.button("Simulate Stream (25 Events)", key="stream_sim_btn"):
        res = simulate_streaming_for_ui(event_count=25, rate_per_second=50)
        st.success(
            f"Simulated {res['events_generated']} events ({res['transport_mode']}): "
            f"unique={res['events_consumed_unique']}, "
            f"dups_suppressed={res['duplicates_suppressed']}, "
            f"dlq={res['dlq_routed']}, archived={res['archived_count']}."
        )
        st.rerun()

    if ctrl2.button("Dispatch Pending Outbox", key="stream_dispatch_btn"):
        pm = dispatch_streaming_outbox_for_ui(batch_size=50)
        if pm.broker_available:
            st.success(f"Dispatched {pm.published}/{pm.attempted} pending events.")
        else:
            st.warning(pm.last_error or "Kafka offline; outbox rows preserved PENDING.")
        st.rerun()

    if ctrl3.button("Consume Bounded Batch", key="stream_consume_btn"):
        cr = consume_streaming_events_for_ui(max_messages=100, timeout_seconds=2.0)
        if cr.status == "COMPLETED":
            st.success(
                f"Consumed {cr.processed_count} new, {cr.duplicate_count} dup, "
                f"{cr.dlq_routed_count} DLQ."
            )
        else:
            st.warning(cr.message or "Kafka offline.")
        st.rerun()

    if ctrl4.button("Archive to Parquet", key="stream_archive_btn"):
        ar = archive_streaming_events_for_ui(max_records=250)
        st.info(
            f"Archive status `{ar.get('status')}`: wrote {ar.get('archived_count', 0)} events "
            f"across {ar.get('batches_written', 0)} Parquet batch(es)."
        )
        st.rerun()

    # B. LIVE EVENT FEED
    st.subheader("B. Operational Event Feed (Metadata Only — Strict PII Exclusion)")
    proc_rows = ss.get("processed_events", [])
    if not proc_rows:
        st.info("No consumed streaming events recorded yet.")
    else:
        proc_df = pd.DataFrame(proc_rows)
        cols = [
            "event_id",
            "event_type",
            "pipeline_name",
            "execution_provenance",
            "business_data_provenance",
            "processing_latency_ms",
            "is_late_event",
            "archived",
            "event_timestamp",
        ]
        keep = [c for c in cols if c in proc_df.columns]
        st.dataframe(proc_df[keep].head(30), width="stretch", hide_index=True)

    # C. TUMBLING WINDOW METRICS
    st.subheader("C. Event-Time Tumbling Window Metrics (Observational)")
    w_choice = st.radio(
        "Window Size",
        options=[1, 5, 10],
        horizontal=True,
        format_func=lambda m: f"{m} minute(s)",
        key="streaming_window_radio",
    )
    w_rows = ss.get(f"windows_{w_choice}m", [])
    if not w_rows:
        st.info(f"No {w_choice}-minute window metrics aggregated yet.")
    else:
        w_df = pd.DataFrame(w_rows)
        w_cols = [
            "pipeline_name",
            "window_start_utc",
            "window_end_utc",
            "total_events",
            "pipeline_completed_count",
            "pipeline_failed_count",
            "quality_failed_count",
            "anomaly_count",
            "duplicate_count",
            "dlq_count",
            "avg_latency_ms",
            "pipeline_failure_rate",
        ]
        st.dataframe(
            w_df[[c for c in w_cols if c in w_df.columns]],
            width="stretch",
            hide_index=True,
        )
        chart_df = w_df[w_df["pipeline_name"] == "ALL"].head(20)
        if not chart_df.empty:
            fig = px.bar(
                chart_df,
                x="window_start_utc",
                y=["total_events", "pipeline_failed_count", "anomaly_count", "dlq_count"],
                barmode="group",
                title=f"Event Volume & Signals per {w_choice}-Min Event-Time Window (ALL)",
            )
            st.plotly_chart(fig, width="stretch")

    # D. OUTBOX STATUS
    st.subheader("D. SQLite Transactional Outbox")
    ob1, ob2, ob3, ob4, ob5 = st.columns(5)
    ob1.metric("Total Outbox", int(outbox_sum.get("total", 0)))
    ob2.metric("Pending", int(outbox_sum.get("pending", 0)))
    ob3.metric("Published", int(outbox_sum.get("published", 0)))
    ob4.metric("Failed", int(outbox_sum.get("failed", 0)))
    ob5.metric("Retry Attempts", int(outbox_sum.get("total_retries", 0)))
    outbox_rows = ss.get("outbox_rows", [])
    if outbox_rows:
        ob_df = pd.DataFrame(outbox_rows)
        ob_cols = [
            "outbox_id",
            "event_type",
            "topic",
            "partition_key",
            "event_status",
            "attempt_count",
            "last_error",
            "created_timestamp",
        ]
        st.dataframe(
            ob_df[[c for c in ob_cols if c in ob_df.columns]].head(25),
            width="stretch",
            hide_index=True,
        )

    # E. CONSUMER HEALTH
    st.subheader("E. Consumer Health & Deduplication")
    c_runs = ss.get("consumer_runs", [])
    lag_disp = ss.get("max_lag_estimate")
    ch1, ch2, ch3 = st.columns(3)
    ch1.metric("Consumer Runs Recorded", len(c_runs))
    ch2.metric("Latest Max Lag", str(lag_disp) if lag_disp is not None else "N/A (Offline)")
    ch3.metric("Late Events in Sample", int(ss.get("late_events_in_sample", 0)))
    if c_runs:
        st.dataframe(pd.DataFrame(c_runs).head(15), width="stretch", hide_index=True)

    # F. DEAD-LETTER QUEUE (DLQ)
    st.subheader("F. Dead-Letter Queue (Poison & Permanent Failure Handling)")
    dlq_rows = ss.get("dlq_rows", [])
    if not dlq_rows:
        st.info("Dead-letter queue is empty.")
    else:
        dlq_df = pd.DataFrame(dlq_rows)
        st.dataframe(
            dlq_df[
                [
                    c
                    for c in [
                        "dlq_id",
                        "event_id",
                        "original_topic",
                        "attempt_count",
                        "dlq_published_to_kafka",
                        "failure_reason",
                        "created_timestamp",
                    ]
                    if c in dlq_df.columns
                ]
            ].head(25),
            width="stretch",
            hide_index=True,
        )
        sel_dlq = st.selectbox(
            "Select DLQ Entry to Validate for Safe Replay",
            options=[r["dlq_id"] for r in dlq_rows],
            key="dlq_replay_select",
        )
        if st.button("Validate & Re-enqueue DLQ Entry", key="dlq_replay_btn"):
            try:
                new_ob = replay_streaming_dlq_for_ui(sel_dlq)
                st.success(f"Validated DLQ entry re-enqueued into outbox `{new_ob}`.")
                st.rerun()
            except Exception as exc:
                st.error(f"Replay blocked by schema safety check: {exc}")

    # G. EVENT ARCHIVE SUMMARY
    st.subheader("G. Partitioned Parquet Event Archive")
    arch = ss.get("archive_stats", {})
    a1, a2, a3, a4 = st.columns(4)
    a1.metric("Archive Files", int(arch.get("total_files", 0)))
    a2.metric("Archive Batches", int(arch.get("total_batches", 0)))
    a3.metric("Archived Records", int(arch.get("total_archived_records", 0)))
    a4.metric("Disk Size (KB)", float(arch.get("total_size_kb", 0.0)))
    batches = arch.get("recent_batches", [])
    if batches:
        st.dataframe(pd.DataFrame(batches), width="stretch", hide_index=True)
