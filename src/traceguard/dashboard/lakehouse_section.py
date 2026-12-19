"""Streamlit Section K — Big Data & Lakehouse Operations (Phase 7A)."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from traceguard.dashboard.data_service import (
    DashboardSnapshot,
    evolve_lakehouse_schema_for_ui,
    generate_lakehouse_scale_data_for_ui,
    preview_lakehouse_maintenance_for_ui,
    reconcile_lakehouse_for_ui,
    run_lakehouse_batch_for_ui,
    run_lakehouse_benchmark_for_ui,
    time_travel_lakehouse_for_ui,
    validate_lakehouse_for_ui,
)


def render_lakehouse_section(snapshot: DashboardSnapshot) -> None:
    """Render Section K without automatically starting a SparkSession on page load."""
    st.divider()
    st.header("K. Big Data & Lakehouse Operations (Apache Spark 4.1.4 & Apache Iceberg 1.12.0)")
    st.caption(
        "Single-machine PySpark local[2] execution paired with Apache Iceberg HadoopCatalog and "
        "pure-Java BareLocalFileSystem 0.1.0 on Windows. Dashboard load reads SQLite & JSON "
        "metadata only; JVM/Spark starts only when you click an action button."
    )

    lh = snapshot.lakehouse_snapshot
    rt = lh.get("runtime", {})

    # ------------------------------------------------------------------
    # A. SPARK & ICEBERG RUNTIME STATUS
    # ------------------------------------------------------------------
    st.subheader("A. Spark & Iceberg Runtime Status")
    java_info = rt.get("java", {})
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Runtime Ready", "YES" if rt.get("ready") else "NO")
    c2.metric("Java Version", f"JDK {java_info.get('major_version') or '?'}")
    c3.metric("PySpark Version", str(rt.get("pyspark_version") or "N/A"))
    c4.metric("Spark Master", str(rt.get("master") or "local[2]"))
    c5.metric("Driver Memory", str(rt.get("driver_memory") or "2g"))

    with st.expander("Spark & Iceberg Environment Details", expanded=False):
        env_rows = [
            {"Setting": "Warehouse URI", "Value": rt.get("warehouse_uri")},
            {"Setting": "Hadoop FS Implementation", "Value": rt.get("filesystem_impl")},
            {"Setting": "Iceberg JAR Cached", "Value": str(rt.get("iceberg_jar_exists"))},
            {"Setting": "BareLocalFS JAR Cached", "Value": str(rt.get("bare_local_fs_jar_exists"))},
            {"Setting": "SQLite Lakehouse Runs", "Value": str(lh.get("recorded_runs", 0))},
            {"Setting": "SQLite Iceberg Snapshots", "Value": str(lh.get("recorded_snapshots", 0))},
        ]
        st.dataframe(pd.DataFrame(env_rows), width="stretch", hide_index=True)

    # ------------------------------------------------------------------
    # B. LAKEHOUSE CATALOG & LAYER OVERVIEW
    # ------------------------------------------------------------------
    st.subheader("B. Lakehouse Catalog & Layer Overview")
    btn1, btn2, btn3 = st.columns(3)
    if btn1.button("Validate Spark & Iceberg Catalog", key="lh_validate_btn"):
        res = validate_lakehouse_for_ui()
        if res.get("valid"):
            st.success(
                f"Validated Spark {res['session']['spark_version']} + Hadoop "
                f"{res['session']['hadoop_version']} ({res['table_count']} catalog tables)."
            )
        else:
            st.error(res.get("error", "Validation failed."))
        st.rerun()

    if btn2.button("Run Spark Bronze->Silver->Gold Batch", key="lh_batch_btn"):
        res = run_lakehouse_batch_for_ui(reconcile_duckdb=True)
        st.success(
            f"Spark Batch {res['status']} | "
            f"Gold Rows={res['daily_revenue'].get('gold_count', 0)} | "
            f"Lineage Versions={res['lineage_versions_recorded']}."
        )
        st.rerun()

    if btn3.button("Run DuckDB Reconciliation", key="lh_reconcile_btn"):
        rec = reconcile_lakehouse_for_ui()
        st.info(
            f"Reconciliation: {rec.get('status')} | "
            f"Spark Rev={rec.get('spark_total_revenue')} vs "
            f"DuckDB Rev={rec.get('duckdb_total_revenue')}"
        )

    runs_df = pd.DataFrame(lh.get("runs", []))
    snaps_df = pd.DataFrame(lh.get("snapshots", []))
    if not snaps_df.empty:
        latest_snaps = snaps_df.drop_duplicates(subset=["table_name"]).loc[
            :,
            [
                col
                for col in [
                    "table_name",
                    "snapshot_id",
                    "operation",
                    "total_records",
                    "total_files",
                    "total_size_bytes",
                    "committed_at",
                ]
                if col in snaps_df.columns
            ],
        ]
        st.dataframe(latest_snaps, width="stretch", hide_index=True)
    else:
        st.info(
            "No Iceberg snapshots recorded yet. Run `traceguard spark run-batch` or click "
            "'Run Spark Bronze->Silver->Gold Batch' above."
        )

    # ------------------------------------------------------------------
    # C. BATCH PIPELINE RUNS & EXECUTION METRICS
    # ------------------------------------------------------------------
    st.subheader("C. Spark Batch Pipeline Runs & Execution Metrics")
    if not runs_df.empty:
        disp_cols = [
            c
            for c in [
                "spark_run_id",
                "pipeline_name",
                "execution_status",
                "records_read",
                "records_written",
                "invalid_records",
                "duration_seconds",
                "target_table",
                "snapshot_id",
                "reconciliation_status",
                "started_timestamp",
            ]
            if c in runs_df.columns
        ]
        st.dataframe(runs_df[disp_cols], width="stretch", hide_index=True)
    else:
        st.caption("No Spark pipeline runs recorded in SQLite yet.")

    # ------------------------------------------------------------------
    # D. DUCKDB VS SPARK RECONCILIATION
    # ------------------------------------------------------------------
    st.subheader("D. DuckDB vs Spark Gold Mart Reconciliation")
    if not runs_df.empty and "pipeline_name" in runs_df.columns:
        gold_runs = runs_df[runs_df["pipeline_name"] == "spark_daily_revenue_mart"]
        if not gold_runs.empty:
            latest_gold = gold_runs.iloc[0].to_dict()
            rec_detail = latest_gold.get("details", {}).get("reconciliation", {})
            d1, d2, d3, d4 = st.columns(4)
            d1.metric("Reconciliation", str(rec_detail.get("status", "N/A")))
            d2.metric("DuckDB Total Rev", f"{rec_detail.get('duckdb_total_revenue', 0.0):,.2f}")
            d3.metric("Spark Total Rev", f"{rec_detail.get('spark_total_revenue', 0.0):,.2f}")
            d4.metric("Max Daily Diff", str(rec_detail.get("max_daily_revenue_diff", "-")))
        else:
            st.caption("Run `spark_daily_revenue_mart` to inspect Gold reconciliation metrics.")

    # ------------------------------------------------------------------
    # E. ICEBERG SNAPSHOTS & TIME TRAVEL EXPLORER
    # ------------------------------------------------------------------
    st.subheader("E. Iceberg Snapshots & Time Travel Explorer")
    if not snaps_df.empty:
        avail_tables = sorted(snaps_df["table_name"].unique().tolist())
        sel_tbl = st.selectbox("Select Iceberg Table", avail_tables, key="lh_tt_table")
        tbl_snaps = snaps_df[snaps_df["table_name"] == sel_tbl]
        st.dataframe(
            tbl_snaps[
                [
                    c
                    for c in [
                        "snapshot_id",
                        "parent_id",
                        "operation",
                        "added_records",
                        "total_records",
                        "total_files",
                        "committed_at",
                    ]
                    if c in tbl_snaps.columns
                ]
            ],
            width="stretch",
            hide_index=True,
        )
        snap_ids = tbl_snaps["snapshot_id"].tolist()
        sel_snap = st.selectbox("Select Snapshot ID (VERSION AS OF)", snap_ids, key="lh_tt_snap")
        if st.button("Query Historical Snapshot (VERSION AS OF)", key="lh_tt_btn"):
            tt_res = time_travel_lakehouse_for_ui(sel_tbl, str(sel_snap), limit=15)
            st.success(
                f"Snapshot {tt_res['snapshot_id']} -> "
                f"{tt_res['historical_row_count']} historical rows "
                f"(current table rows: {tt_res['latest_row_count']})."
            )
            if tt_res.get("sample_rows"):
                st.dataframe(pd.DataFrame(tt_res["sample_rows"]), width="stretch", hide_index=True)

    # ------------------------------------------------------------------
    # F. SCHEMA EVOLUTION HISTORY
    # ------------------------------------------------------------------
    st.subheader("F. Schema Evolution History")
    schemas_df = pd.DataFrame(lh.get("schema_history", []))
    if not schemas_df.empty:
        st.dataframe(
            schemas_df[
                [
                    c
                    for c in [
                        "evolution_id",
                        "table_name",
                        "change_type",
                        "column_name",
                        "column_type",
                        "snapshot_id_before",
                        "snapshot_id_after",
                        "created_timestamp",
                    ]
                    if c in schemas_df.columns
                ]
            ],
            width="stretch",
            hide_index=True,
        )
    else:
        st.caption("No Iceberg schema evolutions recorded yet.")

    with st.expander("Safe Additive Schema Evolution (Nullable Column Only)", expanded=False):
        evo_tbl = st.selectbox(
            "Target Table",
            ["silver.orders", "silver.customers", "gold.daily_revenue"],
            key="lh_evo_tbl",
        )
        evo_col = st.text_input("New Nullable Column Name", "data_quality_tag", key="lh_evo_col")
        evo_type = st.selectbox(
            "Column Type",
            ["STRING", "INT", "BIGINT", "DOUBLE", "BOOLEAN"],
            key="lh_evo_type",
        )
        if st.button("Apply Nullable Column Evolution", key="lh_evo_btn"):
            evo_res = evolve_lakehouse_schema_for_ui(
                evo_tbl, column_name=evo_col, column_type=evo_type
            )
            st.success(f"Schema evolution {evo_res['status']} on {evo_res['table_name']}.")
            st.rerun()

    # ------------------------------------------------------------------
    # G. SCALE BENCHMARK RESULTS: DUCKDB VS SPARK + ICEBERG
    # ------------------------------------------------------------------
    st.subheader("G. Scale Benchmark Results: DuckDB vs Spark + Iceberg")
    latest_bench = lh.get("latest_benchmark")
    benches_df = pd.DataFrame(lh.get("benchmarks", []))

    bc1, bc2 = st.columns(2)
    scale_choice = bc1.selectbox(
        "Scale Dataset Tier (Orders)",
        [100000, 250000, 500000, 1000000],
        index=1,
        key="lh_scale_tier",
    )
    if bc1.button("Generate Chunked Scale Dataset", key="lh_scale_gen_btn"):
        gen = generate_lakehouse_scale_data_for_ui(orders_count=int(scale_choice), seed=42)
        st.success(
            f"Generated {gen['orders_count']:,} orders ({gen['orders_size_mb']} MB) in "
            f"{gen['elapsed_seconds']}s."
        )
        st.rerun()

    if bc2.button("Run DuckDB vs Spark Benchmark", key="lh_bench_run_btn"):
        bench = run_lakehouse_benchmark_for_ui(
            orders_count=int(scale_choice), seed=42, trials=3, warmup=1
        )
        st.success(
            f"Completed {bench['scale_tier_orders']:,}-row benchmark: "
            f"DuckDB={bench['duckdb_median_s']:.4f}s vs "
            f"Spark={bench['spark_median_s']:.4f}s (Faster={bench['faster_engine']})."
        )
        st.rerun()

    if latest_bench:
        m1, m2, m3, m4, m5 = st.columns(5)
        m1.metric("Scale Tier (Orders)", f"{int(latest_bench.get('scale_tier_orders', 0)):,}")
        m2.metric("DuckDB Median (s)", f"{float(latest_bench.get('duckdb_median_s', 0.0)):.4f}")
        m3.metric("Spark Median (s)", f"{float(latest_bench.get('spark_median_s', 0.0)):.4f}")
        m4.metric("Faster Engine", str(latest_bench.get("faster_engine", "N/A")))
        m5.metric(
            "Reconciliation",
            "PASSED" if latest_bench.get("reconciliation_passed") else "MISMATCH",
        )
        chart_df = pd.DataFrame(
            [
                {
                    "Engine": "DuckDB",
                    "Median Duration (s)": float(latest_bench.get("duckdb_median_s", 0.0)),
                },
                {
                    "Engine": "Spark + Iceberg",
                    "Median Duration (s)": float(latest_bench.get("spark_median_s", 0.0)),
                },
            ]
        )
        fig = px.bar(
            chart_df,
            x="Engine",
            y="Median Duration (s)",
            color="Engine",
            title=(
                f"Single-Machine Local Comparison "
                f"({int(latest_bench.get('scale_tier_orders', 0)):,} Orders)"
            ),
        )
        st.plotly_chart(fig, use_container_width=True)
        note = latest_bench.get("interpretation_note") or (
            "Spark executes in single-machine local[2] mode on a 16 GB laptop, not a multi-node "
            "cluster; JVM & Iceberg overhead typically differs from embedded C++ DuckDB."
        )
        st.info(note)

    if not benches_df.empty:
        st.dataframe(
            benches_df[
                [
                    c
                    for c in [
                        "benchmark_id",
                        "orders_count",
                        "duckdb_median_seconds",
                        "spark_median_seconds",
                        "reconciliation_passed",
                        "peak_python_rss_mb",
                        "created_timestamp",
                    ]
                    if c in benches_df.columns
                ]
            ],
            width="stretch",
            hide_index=True,
        )

    # ------------------------------------------------------------------
    # H. ICEBERG TABLE MAINTENANCE PREVIEW
    # ------------------------------------------------------------------
    st.subheader("H. Iceberg Table Maintenance Preview (Non-Destructive)")
    maint_tbl = st.selectbox(
        "Table for File & Snapshot Inspection",
        ["gold.daily_revenue", "silver.orders", "silver.customers", "bronze.orders"],
        key="lh_maint_tbl",
    )
    if st.button("Inspect Files & Manifests (Dry Run)", key="lh_maint_btn"):
        prev = preview_lakehouse_maintenance_for_ui(maint_tbl)
        st.json(prev)

    # ------------------------------------------------------------------
    # I. LAKEHOUSE LINEAGE INTEGRATION
    # ------------------------------------------------------------------
    st.subheader("I. Lakehouse Lineage Integration")
    ds_df = snapshot.lineage_datasets
    if not ds_df.empty and "canonical_path" in ds_df.columns:
        iceberg_ds = ds_df[ds_df["canonical_path"].fillna("").str.startswith("iceberg://")]
        if not iceberg_ds.empty:
            st.dataframe(iceberg_ds, width="stretch", hide_index=True)
        else:
            st.caption("No Iceberg tables registered in Phase 3 lineage yet.")
    ver_df = snapshot.lineage_versions
    if not ver_df.empty and "content_fingerprint" in ver_df.columns:
        ice_vers = ver_df[
            ver_df["content_fingerprint"].fillna("").str.startswith("iceberg_snapshot:")
        ]
        if not ice_vers.empty:
            st.dataframe(ice_vers.head(20), width="stretch", hide_index=True)
