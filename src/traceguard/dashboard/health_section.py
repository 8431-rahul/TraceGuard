"""Dashboard Section M — Unified System Health & Service Readiness."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from traceguard.dashboard.data_service import get_system_health_for_ui


def render_health_section() -> None:
    """Render unified 14-component health checks without launching Spark, Kafka, or Ollama."""
    st.divider()
    st.header("M. Unified System Health & Service Readiness")
    st.caption(
        "Lightweight availability & readiness checks across SQLite, DuckDB, Spark, Iceberg, "
        "Kafka, Ollama, Recovery, & Storage (no external services are auto-started on page load)."
    )

    try:
        report = get_system_health_for_ui()
    except Exception as exc:
        st.error(f"System health check failed: {exc}")
        return

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Overall Status", report.overall_status.value)
    c2.metric("Healthy", report.healthy_count)
    c3.metric("Degraded", report.degraded_count)
    c4.metric("Offline", report.offline_count)
    c5.metric("Not Configured", report.not_configured_count)

    rows = [
        {
            "Subsystem": c.component,
            "Category": c.category,
            "Status": c.status.value,
            "Latency (ms)": round(c.latency_ms, 1),
            "Summary": c.summary,
        }
        for c in report.components
    ]
    st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)
