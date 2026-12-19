"""TraceGuard Enterprise Data Operations Control Center (Streamlit Dashboard)."""

from __future__ import annotations

from datetime import UTC, datetime

import pandas as pd
import plotly.express as px
import streamlit as st

from traceguard.dashboard.ai_section import render_ai_section
from traceguard.dashboard.data_service import (
    compute_dashboard_impact,
    get_lineage_subgraph,
    get_run_quality_checks,
    load_dashboard_snapshot,
    trace_dashboard_column,
)
from traceguard.dashboard.health_section import render_health_section
from traceguard.dashboard.lakehouse_section import render_lakehouse_section
from traceguard.dashboard.lakehouse_streaming_section import render_lakehouse_streaming_section
from traceguard.dashboard.lineage_viz import build_lineage_plotly_figure
from traceguard.dashboard.recovery_section import render_recovery_section
from traceguard.dashboard.streaming_section import render_streaming_section

st.set_page_config(
    page_title="TraceGuard | Data Operations Control Center",
    layout="wide",
    initial_sidebar_state="expanded",
)


def _format_status(value: str | None) -> str:
    return value if value else "NEVER_RUN"


def _transparent_layout(fig):
    fig.update_layout(
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=20, r=20, t=40, b=20),
    )
    return fig


def main() -> None:
    st.title("TraceGuard — Data Operations Control Center")
    st.caption(
        "Phases 1–8 | Pipeline observability, quality gates, ML governance, "
        "lineage, local RAG AI, recovery, Kafka streaming, & Spark/Iceberg Lakehouse"
    )

    with st.sidebar:
        st.header("Operations Controls")
        if st.button("Refresh Dashboard", width="stretch"):
            st.rerun()
        st.text(f"Last loaded (UTC): {datetime.now(UTC).strftime('%Y-%m-%d %H:%M:%S')}")
        st.divider()
        st.subheader("Section Directory")
        st.markdown(
            "- A. Overview & B. Pipeline Status\n"
            "- C. Quality & D. Chaos Lab\n"
            "- E. Historical Trends & F. ML Governance\n"
            "- G. Data Lineage & Impact\n"
            "- H. Local RAG AI Investigation\n"
            "- I. Intelligent Recovery Center\n"
            "- J. Kafka Event Streaming\n"
            "- K. Spark & Iceberg Batch Lakehouse\n"
            "- L. Real-Time Lakehouse Streaming\n"
            "- M. Unified System Health"
        )
        st.divider()
        st.subheader("CLI Quick Reference")
        st.code(
            "traceguard health\n"
            "traceguard init-demo-data\n"
            "traceguard run-all\n"
            "traceguard ml detect --source live\n"
            "traceguard spark streaming status",
            language="powershell",
        )

    try:
        snapshot = load_dashboard_snapshot()
    except Exception as exc:
        st.error(f"Unable to load TraceGuard operational metadata: {exc}")
        return

    # ------------------------------------------------------------------
    # A. OVERVIEW
    # ------------------------------------------------------------------
    st.header("A. Overview")
    ov = snapshot.overview
    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("Total Pipelines", ov["total_pipelines"])
    c2.metric("Total Executions", ov["total_executions"])
    c3.metric("Successful", ov["successful_executions"])
    c4.metric("Failed", ov["failed_executions"])
    c5.metric("Warnings", ov["warning_executions"])
    c6.metric("Success Rate", f"{ov['success_rate_pct']:.1f}%")

    if snapshot.gold_summary["days_covered"] > 0:
        g1, g2, g3, g4 = st.columns(4)
        g1.metric("Gold Days Covered", snapshot.gold_summary["days_covered"])
        g2.metric("Gold Total Revenue", f"${snapshot.gold_summary['total_revenue']:,.2f}")
        g3.metric("Gold Total Transactions", f"{snapshot.gold_summary['total_transactions']:,}")
        g4.metric("Avg Daily Revenue", f"${snapshot.gold_summary['avg_daily_revenue']:,.2f}")

    st.divider()

    # ------------------------------------------------------------------
    # B. PIPELINE MONITORING
    # ------------------------------------------------------------------
    st.header("B. Pipeline Monitoring")
    latest_df = snapshot.latest_pipelines
    if latest_df.empty:
        st.info("No pipelines configured.")
    else:
        display_df = pd.DataFrame(
            {
                "Pipeline Name": latest_df["pipeline_name"],
                "Dataset": latest_df["dataset_name"],
                "Latest Status": latest_df["execution_status"].apply(_format_status),
                "Duration (s)": latest_df["execution_duration"].fillna(0.0).round(3),
                "Records Read": latest_df["records_read"].fillna(0).astype(int),
                "Records Written": latest_df["records_written"].fillna(0).astype(int),
                "Invalid Records": latest_df["number_of_invalid_records"].fillna(0).astype(int),
                "Injected Fault": latest_df["injected_fault"].fillna("-"),
                "Last Execution (UTC)": latest_df["start_timestamp"].fillna("-"),
            }
        )
        st.dataframe(display_df, width="stretch", hide_index=True)

    if not snapshot.gold_daily_revenue.empty:
        with st.expander("Gold Layer Preview — Daily Revenue Trend (DuckDB)", expanded=False):
            fig_rev = px.line(
                snapshot.gold_daily_revenue,
                x="order_date",
                y="daily_revenue",
                markers=True,
                title="Daily Revenue (Gold Mart)",
            )
            st.plotly_chart(_transparent_layout(fig_rev), width="stretch")

    st.divider()

    # ------------------------------------------------------------------
    # C. INCIDENT MANAGEMENT
    # ------------------------------------------------------------------
    st.header("C. Incident Management")
    inc_df = snapshot.incidents
    if inc_df.empty:
        st.success("No operational incidents recorded.")
    else:
        status_options = ["ALL"] + sorted(inc_df["incident_status"].unique().tolist())
        selected_inc_status = st.selectbox("Filter Incident Status", status_options, index=0)
        filtered_inc = (
            inc_df
            if selected_inc_status == "ALL"
            else inc_df[inc_df["incident_status"] == selected_inc_status]
        )

        inc_table = pd.DataFrame(
            {
                "Incident ID": filtered_inc["incident_id"],
                "Pipeline": filtered_inc["pipeline_name"],
                "Incident Type": filtered_inc["incident_type"],
                "Severity": filtered_inc["severity"],
                "Status": filtered_inc["incident_status"],
                "Timestamp (UTC)": filtered_inc["observed_at"],
                "Description": filtered_inc["description"],
            }
        )
        st.dataframe(inc_table, width="stretch", hide_index=True)

        selected_inc_id = st.selectbox(
            "Inspect Incident Evidence",
            filtered_inc["incident_id"].tolist(),
        )
        matched_inc = filtered_inc[filtered_inc["incident_id"] == selected_inc_id].iloc[0]
        st.json(matched_inc["evidence"])

    st.divider()

    # ------------------------------------------------------------------
    # D. DATA QUALITY
    # ------------------------------------------------------------------
    st.header("D. Data Quality")
    runs_df = snapshot.run_history
    quality_df = snapshot.quality_history

    if runs_df.empty:
        st.info("Run pipelines to populate data quality telemetry.")
    else:
        latest_schema_checks = (
            quality_df[quality_df["check_name"] == "schema_validation"]
            if not quality_df.empty
            else pd.DataFrame()
        )
        schema_status = (
            latest_schema_checks.iloc[0]["check_status"]
            if not latest_schema_checks.empty
            else "N/A"
        )
        latest_run = runs_df.iloc[0]
        q1, q2, q3, q4 = st.columns(4)
        q1.metric("Latest Null %", f"{float(latest_run['null_percentage']):.2f}%")
        q2.metric("Latest Duplicate %", f"{float(latest_run['duplicate_percentage']):.2f}%")
        q3.metric("Latest Invalid Records", int(latest_run["number_of_invalid_records"]))
        q4.metric("Latest Schema Check", schema_status)

        chart_df = runs_df.sort_values("start_timestamp").copy()
        col_left, col_right = st.columns(2)
        with col_left:
            fig_null = px.line(
                chart_df,
                x="start_timestamp",
                y="null_percentage",
                color="pipeline_name",
                markers=True,
                title="Null Percentage Over Executions",
            )
            st.plotly_chart(_transparent_layout(fig_null), width="stretch")
        with col_right:
            fig_dup = px.line(
                chart_df,
                x="start_timestamp",
                y="duplicate_percentage",
                color="pipeline_name",
                markers=True,
                title="Duplicate Percentage Over Executions",
            )
            st.plotly_chart(_transparent_layout(fig_dup), width="stretch")

        if not quality_df.empty:
            st.subheader("Quality Check History")
            q_display = quality_df[
                [
                    "run_id",
                    "pipeline_name",
                    "dataset_name",
                    "check_name",
                    "check_status",
                    "observed_value",
                    "expected_value",
                    "failure_message",
                    "executed_at",
                ]
            ]
            st.dataframe(q_display, width="stretch", hide_index=True)

    st.divider()

    # ------------------------------------------------------------------
    # E. PIPELINE RUN HISTORY
    # ------------------------------------------------------------------
    st.header("E. Pipeline Run History")
    if runs_df.empty:
        st.info("No historical runs found.")
    else:
        history_table = runs_df[
            [
                "run_id",
                "pipeline_name",
                "execution_status",
                "records_read",
                "records_written",
                "number_of_invalid_records",
                "null_percentage",
                "duplicate_percentage",
                "execution_duration",
                "injected_fault",
                "start_timestamp",
            ]
        ]
        st.dataframe(history_table, width="stretch", hide_index=True)

        selected_run_id = st.selectbox(
            "Select a Run ID to Inspect Metrics and Errors",
            runs_df["run_id"].tolist(),
        )
        run_row = runs_df[runs_df["run_id"] == selected_run_id].iloc[0]

        r1, r2, r3, r4 = st.columns(4)
        r1.metric("Status", run_row["execution_status"])
        r2.metric(
            "Records Read / Written",
            f"{run_row['records_read']} / {run_row['records_written']}",
        )
        r3.metric("Invalid Records", int(run_row["number_of_invalid_records"]))
        r4.metric("Schema Fingerprint", run_row["schema_fingerprint"] or "N/A")

        if run_row["error_message"]:
            st.error(f"Error / Failure Details: {run_row['error_message']}")

        run_checks_df = get_run_quality_checks(selected_run_id)
        if not run_checks_df.empty:
            st.subheader(f"Quality Checks for {selected_run_id}")
            st.dataframe(
                run_checks_df[
                    [
                        "check_name",
                        "dataset_name",
                        "check_status",
                        "observed_value",
                        "expected_value",
                        "failure_message",
                    ]
                ],
                width="stretch",
                hide_index=True,
            )

        with st.expander("Execution Metadata JSON", expanded=False):
            st.json(run_row["execution_metadata_dict"])

    st.divider()

    # ------------------------------------------------------------------
    # F. MACHINE LEARNING INTELLIGENCE
    # ------------------------------------------------------------------
    st.header("F. Machine Learning Intelligence")
    st.caption(
        "Isolation Forest (per-pipeline) and rolling robust statistical detectors. "
        "Execution provenance and business data provenance are tracked separately."
    )

    models_df = snapshot.ml_models
    anomalies_df = snapshot.ml_anomalies
    evals_df = snapshot.ml_evaluations
    ml_sum = snapshot.ml_summary
    prov = snapshot.provenance_summary

    # A. Data Provenance & Source Separation
    st.subheader("A. Data Provenance & Source Separation")
    st.info(
        "Active Local Pipeline Provenance -> "
        f"Execution: `{prov['configured_execution_provenance']}` | "
        f"Business Data: `{prov['configured_business_data_provenance']}`\n\n"
        "Categories: **SIMULATED BENCHMARK** (`SIMULATED_TELEMETRY`) | "
        "**OBSERVED LOCAL EXECUTION** (`OBSERVED_LOCAL_EXECUTION`) | "
        "**SYNTHETIC BUSINESS DATA** (`SYNTHETIC_DEMO`) | "
        "**PUBLIC DATA** (`PUBLIC_DATA`) | **PRODUCTION DATA** (`PRODUCTION_DATA`)"
    )

    p1, p2, p3, p4 = st.columns(4)
    p1.metric("SIMULATED BENCHMARK Anomalies", prov["simulated_telemetry_anomalies"])
    p2.metric("OBSERVED LOCAL EXECUTION Anomalies", prov["observed_local_anomalies"])
    p3.metric("SYNTHETIC BUSINESS DATA Anomalies", prov["synthetic_demo_anomalies"])
    p4.metric(
        "PUBLIC / PRODUCTION DATA Anomalies",
        prov["public_data_anomalies"] + prov["production_data_anomalies"],
    )

    s1, s2, s3 = st.columns(3)
    s1.metric("Simulated Active Models", ml_sum["simulated_models_count"])
    s2.metric("Live Active Models", ml_sum["live_models_count"])
    ready_count = (
        int((snapshot.live_readiness["Readiness Status"] == "READY").sum())
        if not snapshot.live_readiness.empty
        else 0
    )
    total_streams = len(snapshot.live_readiness)
    s3.metric("Live Streams Ready", f"{ready_count} / {total_streams}")

    if not snapshot.live_readiness.empty:
        if ready_count < total_streams:
            st.warning(
                "Some LIVE streams have fewer observations than the configured minimum baseline "
                "requirement and report `INSUFFICIENT_LIVE_BASELINE`. Simulated baselines are "
                "never substituted for LIVE scoring."
            )
        st.dataframe(snapshot.live_readiness, width="stretch", hide_index=True)

    # A2. Detection & Calibration Governance
    st.subheader("A2. Detection & Calibration Governance")
    if snapshot.governance_warnings:
        st.warning(
            "Governance Alert — Active detector exceeds configured FP target "
            "or lacks calibration:\n- "
            + "\n- ".join(snapshot.governance_warnings)
        )
    if not snapshot.governance_table.empty:
        gov_display = snapshot.governance_table.copy()
        for col in ("Target FP Rate", "Observed Calibration FPR", "Holdout FPR"):
            if col in gov_display.columns:
                gov_display[col] = pd.to_numeric(gov_display[col], errors="coerce").round(3)
        st.dataframe(gov_display, width="stretch", hide_index=True)

    # B. Model Calibration
    st.subheader("B. Model Calibration")
    if models_df.empty:
        st.info(
            "No ML models registered yet. Run `traceguard ml generate-history` and "
            "`traceguard ml train`."
        )
    else:
        active_models = models_df[models_df["is_active"] == 1]
        latest_model = active_models.iloc[0] if not active_models.empty else models_df.iloc[0]
        total_train_obs = int(
            active_models["training_observation_count"].sum()
            if not active_models.empty
            else models_df["training_observation_count"].sum()
        )
        total_cal_obs = int(
            active_models["calibration_observation_count"].sum()
            if not active_models.empty
            else models_df["calibration_observation_count"].sum()
        )
        m1, m2, m3, m4, m5 = st.columns(5)
        m1.metric("Trained Models", ml_sum["trained_models_count"])
        m2.metric("Training Obs", total_train_obs)
        m3.metric("Calibration Obs", total_cal_obs)
        m4.metric("Last Training Date", str(latest_model["training_timestamp"])[:10])
        m5.metric("Latest Source Type", str(latest_model["training_source_type"]))

        model_table = pd.DataFrame(
            {
                "Pipeline": models_df["pipeline_name"],
                "Source Type": models_df["training_source_type"],
                "Exec Provenance": models_df.get(
                    "execution_provenance", pd.Series(dtype=str)
                ).fillna("-"),
                "Business Data": models_df.get(
                    "business_data_provenance", pd.Series(dtype=str)
                ).fillna("-"),
                "Version": models_df["model_version"],
                "Algorithm": models_df["algorithm"],
                "Status": models_df["status"],
                "Cal Status": models_df.get(
                    "calibration_status", pd.Series(dtype=str)
                ).fillna("-"),
                "Active": models_df["is_active"].apply(lambda v: "YES" if v == 1 else "NO"),
                "Train Obs": models_df["training_observation_count"].astype(int),
                "Cal Obs": models_df["calibration_observation_count"].fillna(0).astype(int),
                "Cal FPR": pd.to_numeric(
                    models_df.get("observed_calibration_fpr", pd.Series(dtype=float)),
                    errors="coerce",
                ).round(3),
                "Threshold": models_df["calibration_threshold"].round(4),
                "Trained At (UTC)": models_df["training_timestamp"].str.slice(0, 19),
            }
        )
        st.dataframe(model_table, width="stretch", hide_index=True)

    # C. Data Completeness (Business Gold Days)
    st.subheader("C. Business Data Completeness (UTC)")
    bc = snapshot.business_completeness
    bc1, bc2, bc3 = st.columns(3)
    bc1.metric("Complete Business Days", bc["complete_business_days"])
    bc2.metric("Excluded Partial Days", bc["excluded_partial_days"])
    bc3.metric("Timezone Standard", bc["timezone"])
    if not snapshot.excluded_partial_days.empty:
        st.caption(
            "Incomplete daily observations are preserved for auditability and excluded from "
            "business baselines and daily anomaly scoring."
        )
        st.dataframe(snapshot.excluded_partial_days, width="stretch", hide_index=True)

    # D. Anomaly Overview & Monitoring
    st.subheader("D. Anomaly Overview & Monitoring")
    a1, a2, a3, a4, a5 = st.columns(5)
    a1.metric("Total Detected Anomalies", ml_sum["total_anomalies"])
    a2.metric("High / Critical Severity", ml_sum["high_severity_anomalies"])
    a3.metric("Medium Severity", ml_sum["medium_severity_anomalies"])
    a4.metric("Simulated Anomalies", ml_sum["simulated_anomalies"])
    a5.metric("Live Anomalies", ml_sum["live_anomalies"])

    if not anomalies_df.empty:
        trend_df = anomalies_df.copy()
        trend_df["obs_day"] = (
            trend_df["observation_date"]
            .fillna(trend_df["detection_timestamp"].str.slice(0, 10))
            .astype(str)
        )
        trend_counts = (
            trend_df.groupby(["obs_day", "source_type"], as_index=False)["anomaly_id"]
            .count()
            .rename(columns={"anomaly_id": "anomaly_count"})
            .sort_values("obs_day")
        )
        fig_anom = px.bar(
            trend_counts,
            x="obs_day",
            y="anomaly_count",
            color="source_type",
            title="Detected Anomalies Over Time (Simulated vs Live)",
            barmode="stack",
        )
        st.plotly_chart(_transparent_layout(fig_anom), width="stretch")

    if anomalies_df.empty:
        st.info(
            "No anomalies detected yet. Run `traceguard ml detect --source simulated` or `live`."
        )
    else:
        src_filter = st.selectbox(
            "Filter Anomaly Source Type",
            ["ALL", "LIVE", "SIMULATED"],
            index=0,
        )
        filtered_anom = (
            anomalies_df
            if src_filter == "ALL"
            else anomalies_df[anomalies_df["source_type"] == src_filter]
        )

        if filtered_anom.empty:
            st.info(f"No anomalies recorded for source type '{src_filter}'.")
        else:
            anom_table = pd.DataFrame(
                {
                    "Anomaly ID": filtered_anom["anomaly_id"],
                    "Pipeline": filtered_anom["pipeline_name"].fillna("-"),
                    "Detector": filtered_anom["detector_name"],
                    "Gov Status": filtered_anom.get(
                        "detector_operational_status", pd.Series(dtype=str)
                    ).fillna("ACTIVE"),
                    "Model Version": filtered_anom["model_version"],
                    "Anomaly Type": filtered_anom["anomaly_type"],
                    "Severity": filtered_anom["severity"],
                    "Observed": filtered_anom["observed_value"],
                    "Expected": filtered_anom["expected_value"],
                    "Dev %": filtered_anom["percentage_deviation"],
                    "Score": filtered_anom["anomaly_score"].round(4),
                    "Timestamp (UTC)": filtered_anom["observation_timestamp"]
                    .fillna(filtered_anom["detection_timestamp"])
                    .str.slice(0, 19),
                    "Source Type": filtered_anom["source_type"],
                    "Exec Provenance": filtered_anom.get(
                        "execution_provenance", pd.Series(dtype=str)
                    ).fillna("-"),
                    "Business Data": filtered_anom.get(
                        "business_data_provenance", pd.Series(dtype=str)
                    ).fillna("-"),
                }
            )
            st.dataframe(anom_table, width="stretch", hide_index=True)

            # Anomaly Investigation
            st.markdown("**Anomaly Investigation**")
            selected_anom_id = st.selectbox(
                "Select Anomaly ID to Investigate",
                filtered_anom["anomaly_id"].tolist(),
            )
            sel = filtered_anom[filtered_anom["anomaly_id"] == selected_anom_id].iloc[0]

            inv1, inv2, inv3, inv4, inv5 = st.columns(5)
            obs_str = (
                f"{sel['observed_value']}"
                if pd.notna(sel.get("observed_value"))
                else "N/A"
            )
            exp_str = (
                f"{sel['expected_value']}"
                if pd.notna(sel.get("expected_value"))
                else "N/A"
            )
            score_thresh_str = (
                f"{float(sel['anomaly_score']):.3f} / "
                f"{float(sel['configured_threshold']):.3f}"
            )
            inv1.metric("Observed Value", obs_str)
            inv2.metric("Expected Value", exp_str)
            inv3.metric(
                "Deviation %",
                f"{float(sel['percentage_deviation']):+.1f}%"
                if pd.notna(sel.get("percentage_deviation"))
                else "N/A",
            )
            inv4.metric("Score / Threshold", score_thresh_str)
            inv5.metric("Model Version", str(sel["model_version"]))

            st.info(
                f"**Source Type:** {sel['source_type']} | "
                f"**Exec Provenance:** {sel.get('execution_provenance') or '-'} | "
                f"**Business Data:** {sel.get('business_data_provenance') or '-'} | "
                f"**Detector:** {sel['detector_name']} "
                f"({sel.get('detector_operational_status') or 'ACTIVE'}) | "
                f"**Severity:** {sel['severity']}\n\n"
                f"{sel['explanation']}\n\n"
                f"**Recommended Investigation:** {sel['recommended_investigation']}"
            )

            col_obs, col_base = st.columns(2)
            with col_obs:
                st.markdown("**Observed Metric Values**")
                st.json(sel["observed_metrics"])
            with col_base:
                st.markdown("**Historical Baseline Values**")
                st.json(sel["baseline_metrics"])

            signals_list = sel["contributing_signals"]
            if signals_list:
                st.markdown("**Top Supporting Features**")
                st.dataframe(pd.DataFrame(signals_list), width="stretch", hide_index=True)

    # E. Model Evaluation
    st.subheader("E. Model Evaluation (Synthetic Chronological Holdout)")
    if evals_df.empty:
        st.info("No evaluations recorded yet. Run `traceguard ml evaluate` to benchmark detectors.")
    else:
        st.caption(
            "Evaluation dataset: SIMULATED_HOLDOUT (chronological 60/20/20 split; synthetic "
            "benchmark performance does not represent production accuracy)."
        )
        eval_table = pd.DataFrame(
            {
                "Pipeline": evals_df["pipeline_name"],
                "Detector": evals_df["detector_name"],
                "Gov Status": evals_df.get(
                    "detector_operational_status", pd.Series(dtype=str)
                ).fillna("-"),
                "Cal Status": evals_df.get(
                    "calibration_status", pd.Series(dtype=str)
                ).fillna("-"),
                "Version": evals_df["model_version"],
                "Train Obs": evals_df["training_observation_count"].fillna(0).astype(int),
                "Cal Obs": evals_df["calibration_observation_count"].fillna(0).astype(int),
                "Test Obs": evals_df["total_test_observations"],
                "TP": evals_df["true_positives"],
                "FP": evals_df["false_positives"],
                "FN": evals_df["false_negatives"],
                "TN": evals_df["true_negatives"],
                "Precision": evals_df["precision_score"].round(3),
                "Recall": evals_df["recall_score"].round(3),
                "F1": evals_df["f1_score"].round(3),
                "Target FP": pd.to_numeric(
                    evals_df.get("target_false_positive_rate", pd.Series(dtype=float)),
                    errors="coerce",
                ).round(3),
                "Cal FPR": pd.to_numeric(
                    evals_df.get("observed_calibration_fpr", pd.Series(dtype=float)),
                    errors="coerce",
                ).round(3),
                "Holdout FPR": evals_df["false_positive_rate"].fillna(0.0).round(3),
                "ROC-AUC": evals_df["roc_auc"].round(3),
                "Exec Prov": evals_df.get(
                    "execution_provenance", pd.Series(dtype=str)
                ).fillna("-"),
                "Biz Prov": evals_df.get(
                    "business_data_provenance", pd.Series(dtype=str)
                ).fillna("-"),
                "Confusion Matrix [[TN,FP],[FN,TP]]": evals_df["confusion_matrix"].astype(str),
            }
        )
        st.dataframe(eval_table, width="stretch", hide_index=True)

    # ------------------------------------------------------------------
    # G. DATA LINEAGE & IMPACT ANALYSIS
    # ------------------------------------------------------------------
    st.header("G. Data Lineage & Impact Analysis")
    st.caption(
        "Dataset-level, pipeline-level, version-aware, and column-level lineage backed by "
        "declarative rules and runtime SQLite metadata."
    )

    graph_summary = snapshot.lineage_graph_data.get("summary", {})
    g1, g2, g3, g4, g5 = st.columns(5)
    g1.metric("Registered Datasets", graph_summary.get("dataset_nodes", 0))
    g2.metric("Pipelines", graph_summary.get("pipeline_nodes", 0))
    g3.metric("Lineage Edges", graph_summary.get("edges", 0))
    g4.metric("Column Mappings", graph_summary.get("column_mappings", 0))
    g5.metric("Cycles Detected", graph_summary.get("cycles_detected", 0))

    # A. Dataset Inventory
    st.subheader("A. Dataset Inventory")
    if snapshot.lineage_datasets.empty:
        st.info("No datasets registered yet. Run `traceguard lineage discover`.")
    else:
        st.dataframe(snapshot.lineage_datasets, width="stretch", hide_index=True)

    # B. Lineage Explorer
    st.subheader("B. Lineage Explorer")
    ds_ids = (
        snapshot.lineage_datasets["Dataset ID"].tolist()
        if not snapshot.lineage_datasets.empty
        else []
    )
    pipe_names = (
        snapshot.latest_pipelines["pipeline_name"].tolist()
        if not snapshot.latest_pipelines.empty
        else ["customers_ingestion", "orders_ingestion", "daily_revenue_mart"]
    )
    node_options = (
        ["ALL"] + [f"dataset:{d}" for d in ds_ids] + [f"pipeline:{p}" for p in pipe_names]
    )
    col_f1, col_f2 = st.columns([2, 1])
    with col_f1:
        selected_center = st.selectbox("Focus Node (Dataset or Pipeline)", node_options, index=0)
    with col_f2:
        dir_choice = st.selectbox(
            "Traversal Filter",
            ["Full Lineage", "Upstream Only", "Downstream Only"],
            index=0,
        )
    dir_mode = (
        "upstream"
        if dir_choice == "Upstream Only"
        else ("downstream" if dir_choice == "Downstream Only" else "full")
    )
    center_param = None if selected_center == "ALL" else selected_center
    subgraph = (
        get_lineage_subgraph(center_param, mode=dir_mode)
        if center_param is not None
        else snapshot.lineage_graph_data
    )

    impacted_map: dict[str, str] = {}
    if not snapshot.lineage_incident_impacts.empty:
        for _, row_imp in snapshot.lineage_incident_impacts.iterrows():
            aid = str(row_imp["impacted_asset_id"])
            cls = str(row_imp["impact_classification"])
            if cls == "CONFIRMED_IMPACTED" or aid not in impacted_map:
                impacted_map[aid] = cls

    fig_lineage = build_lineage_plotly_figure(
        subgraph,
        latest_versions_by_ds=snapshot.lineage_graph_data.get("latest_versions_by_ds", {}),
        impacted_statuses=impacted_map,
        center_node=center_param,
    )
    st.plotly_chart(fig_lineage, width="stretch")

    # C. Impact Analysis
    st.subheader("C. Downstream Impact Analysis")
    imp_kind = st.radio(
        "Select Impact Root Type",
        ["Dataset", "Pipeline"],
        horizontal=True,
    )
    if imp_kind == "Dataset" and ds_ids:
        sel_root = st.selectbox("Root Dataset", ds_ids, index=0, key="impact_root_ds")
        snap_imp = compute_dashboard_impact(dataset_id=sel_root)
    else:
        sel_root = st.selectbox("Root Pipeline", pipe_names, index=0, key="impact_root_pipe")
        snap_imp = compute_dashboard_impact(pipeline_name=sel_root)

    im1, im2, im3, im4, im5 = st.columns(5)
    im1.metric("Direct Downstream DS", len(snap_imp.direct_downstream_datasets))
    im2.metric("Indirect Downstream DS", len(snap_imp.transitive_downstream_datasets))
    im3.metric("Affected Pipelines", len(snap_imp.affected_pipelines))
    im4.metric("Affected Business Outputs", len(snap_imp.affected_business_outputs))
    im5.metric("Max Impact Depth", snap_imp.max_impact_depth)

    op_failures = sum(
        1
        for it in snap_imp.impacted_items
        if it.operational_status.value
        in {"PIPELINE_FAILED", "DEPENDENCY_BLOCKED", "OUTPUT_NOT_REFRESHED"}
    )
    potential_impacts = sum(
        1
        for it in snap_imp.impacted_items
        if it.impact_classification.value == "POTENTIALLY_IMPACTED"
    )
    confirmed_integrity = sum(
        1
        for it in snap_imp.impacted_items
        if it.impact_classification.value == "CONFIRMED_IMPACTED"
        and it.asset_type in {"DATASET", "BUSINESS_OUTPUT"}
    )
    preserved_valid_cnt = sum(
        1 for it in snap_imp.impacted_items if it.preserved_valid_version_id
    )
    recovered_cnt = sum(
        1
        for it in snap_imp.impacted_items
        if it.impact_classification.value == "VALIDATED_RECOVERED"
    )
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Confirmed Operational Failures", op_failures)
    c2.metric("Potential Downstream Data Impact", potential_impacts)
    c3.metric("Confirmed Dataset Integrity Failures", confirmed_integrity)
    c4.metric("Preserved Valid Versions", preserved_valid_cnt)
    c5.metric("Validated Recoveries", recovered_cnt)

    if snap_imp.impacted_items:
        imp_df = pd.DataFrame(
            [
                {
                    "Asset": it.asset_id,
                    "Type": it.asset_type,
                    "Operational Status": it.operational_status.value,
                    "Data Impact": it.impact_classification.value,
                    "Dataset Validity": it.dataset_validity or "-",
                    "Stale Risk": "YES" if it.is_stale else "NO",
                    "Preserved Valid Version": it.preserved_valid_version_id or "-",
                    "Latest Version": it.latest_version_id or "-",
                    "Depth": it.impact_depth,
                    "Dependency Origin": it.dependency_origin,
                    "Path": it.dependency_path,
                    "Evidence / Explanation": it.explanation,
                }
                for it in snap_imp.impacted_items
            ]
        )
        st.dataframe(imp_df, width="stretch", hide_index=True)
    else:
        st.info("No downstream assets depend on this root.")

    # D. Column Lineage
    st.subheader("D. Column Lineage")
    col_df = snapshot.lineage_column_mappings
    if col_df.empty:
        st.info("No column-level mappings recorded yet.")
    else:
        col_pairs = sorted(
            set(
                list(zip(col_df["source_dataset"], col_df["source_column"], strict=True))
                + list(zip(col_df["target_dataset"], col_df["target_column"], strict=True))
            )
        )
        pair_labels = [f"{d}:{c}" for d, c in col_pairs if c != "*"]
        if pair_labels:
            chosen_col = st.selectbox("Inspect Column Transformation Path", pair_labels, index=0)
            c_ds, c_name = chosen_col.split(":", 1)
            trace = trace_dashboard_column(dataset_id=c_ds, column_name=c_name)
            up_df = pd.DataFrame(trace["upstream_mappings"])
            dn_df = pd.DataFrame(trace["downstream_mappings"])
            c_up, c_dn = st.columns(2)
            with c_up:
                st.markdown("**Upstream Column Sources**")
                if up_df.empty:
                    st.info("Root source column (no upstream transformations).")
                else:
                    st.dataframe(
                        up_df[
                            [
                                "source_dataset",
                                "source_column",
                                "transformation_type",
                                "target_dataset",
                                "target_column",
                                "pipeline_name",
                                "evidence_source",
                            ]
                        ],
                        width="stretch",
                        hide_index=True,
                    )
            with c_dn:
                st.markdown("**Downstream Column Targets**")
                if dn_df.empty:
                    st.info("Terminal target column (no further downstream mappings).")
                else:
                    st.dataframe(
                        dn_df[
                            [
                                "source_dataset",
                                "source_column",
                                "transformation_type",
                                "target_dataset",
                                "target_column",
                                "pipeline_name",
                                "evidence_source",
                            ]
                        ],
                        width="stretch",
                        hide_index=True,
                    )

    # E. Version History
    st.subheader("E. Dataset Version History")
    ver_df = snapshot.lineage_versions
    if ver_df.empty:
        st.info("No runtime dataset versions recorded yet. Run `traceguard run-all`.")
    else:
        ver_filter_ds = st.selectbox(
            "Filter Version History by Dataset",
            ["ALL"] + sorted(ver_df["dataset_id"].unique().tolist()),
            index=0,
        )
        ver_view = (
            ver_df
            if ver_filter_ds == "ALL"
            else ver_df[ver_df["dataset_id"] == ver_filter_ds]
        )
        ver_display = pd.DataFrame(
            {
                "Version ID": ver_view["dataset_version_id"],
                "Dataset": ver_view["dataset_id"],
                "Producing Pipeline": ver_view["producing_pipeline"],
                "Producing Run": ver_view["producing_run_id"],
                "Status": ver_view["version_status"],
                "Record Count": ver_view["record_count"],
                "Schema FP": ver_view["schema_fingerprint"].fillna("-"),
                "Content FP": ver_view["content_fingerprint"].fillna("-"),
                "Created At (UTC)": ver_view["created_timestamp"].str.slice(0, 19),
                "Provenance": ver_view["business_data_provenance"],
            }
        )
        st.dataframe(ver_display, width="stretch", hide_index=True)

    # F. Incident Impact
    st.subheader("F. Incident Lineage Impact")
    inc_imp_df = snapshot.lineage_incident_impacts
    if inc_imp_df.empty:
        st.info("No incident downstream impact records recorded yet.")
    else:
        inc_ids = sorted(inc_imp_df["incident_id"].unique().tolist())
        sel_inc = st.selectbox("Select Incident ID for Lineage Impact", inc_ids, index=0)
        sel_inc_df = inc_imp_df[inc_imp_df["incident_id"] == sel_inc]
        inc_op = int(
            sel_inc_df.get("operational_status", pd.Series(dtype=str))
            .isin(["PIPELINE_FAILED", "DEPENDENCY_BLOCKED", "OUTPUT_NOT_REFRESHED"])
            .sum()
        )
        inc_pot = int(
            (sel_inc_df["impact_classification"] == "POTENTIALLY_IMPACTED").sum()
        )
        inc_conf = int(
            (
                (sel_inc_df["impact_classification"] == "CONFIRMED_IMPACTED")
                & sel_inc_df["impacted_asset_type"].isin(["DATASET", "BUSINESS_OUTPUT"])
            ).sum()
        )
        inc_pres = int(
            sel_inc_df.get("preserved_valid_version_id", pd.Series(dtype=object))
            .notna()
            .sum()
        )
        inc_rec = int(
            (sel_inc_df["impact_classification"] == "VALIDATED_RECOVERED").sum()
        )
        ii1, ii2, ii3, ii4, ii5 = st.columns(5)
        ii1.metric("Operational Failures", inc_op)
        ii2.metric("Potential Data Impact", inc_pot)
        ii3.metric("Confirmed Integrity Failures", inc_conf)
        ii4.metric("Preserved Valid Versions", inc_pres)
        ii5.metric("Validated Recoveries", inc_rec)

        inc_display = pd.DataFrame(
            {
                "Incident ID": sel_inc_df["incident_id"],
                "Root Pipeline": sel_inc_df["root_pipeline_name"],
                "Root Run": sel_inc_df["root_run_id"],
                "Impacted Asset": sel_inc_df["impacted_asset_id"],
                "Type": sel_inc_df["impacted_asset_type"],
                "Operational Status": sel_inc_df.get(
                    "operational_status", pd.Series(dtype=str)
                ).fillna("NONE"),
                "Data Impact": sel_inc_df["impact_classification"],
                "Dataset Validity": sel_inc_df.get(
                    "dataset_validity", pd.Series(dtype=str)
                ).fillna("-"),
                "Stale Risk": sel_inc_df.get(
                    "is_stale", pd.Series(dtype=int)
                ).apply(lambda v: "YES" if v == 1 else "NO"),
                "Preserved Valid Ver": sel_inc_df.get(
                    "preserved_valid_version_id", pd.Series(dtype=str)
                ).fillna("-"),
                "Depth": sel_inc_df["impact_depth"],
                "Version Ref": sel_inc_df["dataset_version_id"].fillna("-"),
                "Path": sel_inc_df["dependency_path"],
                "Explanation": sel_inc_df["explanation"],
            }
        )
        st.dataframe(inc_display, width="stretch", hide_index=True)

    # ------------------------------------------------------------------
    # H. AI INCIDENT INTELLIGENCE
    # ------------------------------------------------------------------
    render_ai_section(snapshot)

    # ------------------------------------------------------------------
    # I. INTELLIGENT RECOVERY CENTER
    # ------------------------------------------------------------------
    render_recovery_section(snapshot)

    # ------------------------------------------------------------------
    # J. REAL-TIME STREAMING OPERATIONS
    # ------------------------------------------------------------------
    render_streaming_section(snapshot)

    # ------------------------------------------------------------------
    # K. BIG DATA & LAKEHOUSE OPERATIONS
    # ------------------------------------------------------------------
    render_lakehouse_section(snapshot)

    # ------------------------------------------------------------------
    # L. REAL-TIME LAKEHOUSE OPERATIONS
    # ------------------------------------------------------------------
    render_lakehouse_streaming_section(snapshot)

    # ------------------------------------------------------------------
    # M. UNIFIED SYSTEM HEALTH & SERVICE READINESS
    # ------------------------------------------------------------------
    render_health_section()


if __name__ == "__main__":
    main()
