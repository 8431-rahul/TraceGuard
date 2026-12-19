"""Streamlit Section I — Intelligent Recovery Center (Phase 5, Human-Approved)."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from traceguard.dashboard.data_service import (
    DashboardSnapshot,
    approve_recovery_plan_for_ui,
    create_recovery_plan_for_ui,
    execute_recovery_plan_for_ui,
    get_recovery_advisory_for_ui,
    get_recovery_execution_detail,
    get_recovery_versions_for_ui,
    run_recovery_dry_run_for_ui,
)
from traceguard.recovery.models import RecoveryAction


def render_recovery_section(snapshot: DashboardSnapshot) -> None:
    """Render Section I — Intelligent Recovery Center with separate plan, approval, & execution."""
    st.divider()
    st.header("I. Intelligent Recovery Center (Deterministic & Human-Approved)")
    st.caption(
        "AI is strictly advisory. Every recovery plan is deterministic, hashed, dry-run tested, "
        "explicitly authorized by a human operator phrase, staged in isolation, validated, "
        "and reconciled before atomic promotion."
    )

    # A. RECOVERY OVERVIEW
    st.subheader("A. Recovery Overview")
    ov = snapshot.recovery_overview
    r1, r2, r3, r4, r5 = st.columns(5)
    r1.metric("Recovery Plans", int(ov.get("total_plans", 0)))
    r2.metric("Awaiting Approval", int(ov.get("awaiting_approval", 0)))
    r3.metric("Running Recoveries", int(ov.get("running_recoveries", 0)))
    r4.metric("Successful Recoveries", int(ov.get("successful_recoveries", 0)))
    r5.metric("Failed Recoveries", int(ov.get("failed_recoveries", 0)))

    inc_df = snapshot.incidents
    plans_df = snapshot.recovery_plans

    # B. PLAN BUILDER
    st.subheader("B. Plan Builder")
    if inc_df.empty:
        st.info("No operational incidents recorded yet. Inject a fault to test recovery planning.")
    else:
        inc_ids = inc_df["incident_id"].tolist()
        sel_inc = st.selectbox("Select Incident for Recovery Planning", inc_ids, index=0)
        inc_meta = inc_df[inc_df["incident_id"] == sel_inc].iloc[0]
        rec_state = inc_meta.get("recovery_state") or inc_meta.get("incident_status") or "OPEN"
        st.caption(
            f"Pipeline: `{inc_meta['pipeline_name']}` | Type: `{inc_meta['incident_type']}` | "
            f"Incident Status: `{inc_meta['incident_status']}` | Recovery State: `{rec_state}`"
        )
        adv = get_recovery_advisory_for_ui(sel_inc)
        if adv and adv.proposed_action:
            st.caption(
                f"AI Advisory Recommendation (Non-Authoritative): `{adv.proposed_action.value}` "
                f"from `{adv.source_investigation_id}`."
            )

        c_b1, c_b2, c_b3 = st.columns(3)
        action_choices = [a.value for a in RecoveryAction]
        with c_b1:
            sel_action = st.selectbox("Allowlisted Recovery Action", action_choices, index=1)
        ds_list = (
            snapshot.lineage_datasets["Dataset ID"].tolist()
            if not snapshot.lineage_datasets.empty
            else ["silver.orders", "silver.customers", "gold.daily_revenue"]
        )
        with c_b2:
            sel_ds = st.selectbox("Target Dataset (Restore / Check)", ds_list, index=0)
        with c_b3:
            builder_op = st.text_input("Planner Operator Label", value="data_ops_lead")

        win_col1, win_col2 = st.columns(2)
        with win_col1:
            w_start = st.text_input(
                "Optional Replay Window Start (UTC ISO)",
                value="",
                placeholder="e.g. 2026-11-15T00:00:00Z",
            )
        with win_col2:
            w_end = st.text_input(
                "Optional Replay Window End (UTC ISO)",
                value="",
                placeholder="e.g. 2026-11-18T23:59:59Z",
            )

        if st.button("Generate Deterministic Recovery Plan", type="primary"):
            try:
                plan = create_recovery_plan_for_ui(
                    incident_id=sel_inc,
                    action=sel_action,
                    target_dataset_id=(
                        sel_ds
                        if sel_action
                        in {
                            RecoveryAction.RESTORE_PREVIOUS_VALID_VERSION.value,
                            RecoveryAction.REVALIDATE_DATASET.value,
                            RecoveryAction.RECONCILE_OUTPUT.value,
                        }
                        else None
                    ),
                    replay_window_start=w_start.strip() or None,
                    replay_window_end=w_end.strip() or None,
                    operator_label=builder_op.strip() or "dashboard_operator",
                )
                st.session_state["active_recovery_plan_id"] = plan.plan_id
                st.success(
                    f"Generated Plan `{plan.plan_id}` (status={plan.plan_status.value}, "
                    f"hash={plan.plan_hash[:16]}...)"
                )
                st.rerun()
            except Exception as exc:
                st.error(f"Plan creation failed: {exc}")

    # C. DRY-RUN PREVIEW & D. HUMAN APPROVAL & E. RECOVERY EXECUTION
    st.subheader("C. Dry-Run Preview, D. Approval & E. Execution")
    if plans_df.empty:
        st.info("No recovery plans generated yet. Use Plan Builder above to create one.")
    else:
        plan_ids = plans_df["plan_id"].tolist()
        default_idx = 0
        active_pid = st.session_state.get("active_recovery_plan_id")
        if active_pid in plan_ids:
            default_idx = plan_ids.index(active_pid)
        sel_plan_id = st.selectbox("Active Recovery Plan", plan_ids, index=default_idx)
        prow = plans_df[plans_df["plan_id"] == sel_plan_id].iloc[0]

        p1, p2, p3, p4 = st.columns(4)
        p1.metric("Action", str(prow["recovery_action"]))
        p2.metric("Plan Status", str(prow["plan_status"]))
        p3.metric("Risk Level", str(prow["risk_level"]))
        p4.metric("Expires (UTC)", str(prow["expiration_timestamp"])[:19])
        st.caption(
            f"Plan Hash: `{prow['plan_hash']}` | Pipeline: `{prow['affected_pipeline']}` | "
            f"Execution Order: `{' -> '.join(prow['execution_order'])}`"
        )

        # C. Dry-Run Preview
        if st.button("Run Dry-Run Preview (DRY_RUN_ONLY)"):
            try:
                preview = run_recovery_dry_run_for_ui(sel_plan_id)
                st.session_state[f"dry_run_{sel_plan_id}"] = preview.model_dump()
                st.rerun()
            except Exception as exc:
                st.error(f"Dry-run failed: {exc}")

        dry_data = st.session_state.get(f"dry_run_{sel_plan_id}")
        if dry_data:
            st.info(
                f"[{dry_data['mode']}] {dry_data['dry_run_id']} — {dry_data['expected_outcome']}"
            )
            d1, d2 = st.columns(2)
            with d1:
                st.markdown(f"**Input Datasets:** {', '.join(dry_data['input_datasets']) or '-'}")
                st.markdown(
                    f"**Output Datasets:** {', '.join(dry_data['expected_output_datasets']) or '-'}"
                )
                bkp_txt = ", ".join(dry_data["backup_requirements"]) or "None"
                st.markdown(f"**Backup Requirements:** {bkp_txt}")
            with d2:
                st.markdown(
                    f"**Passed Preconditions:** {len(dry_data['passed_preconditions'])} | "
                    f"**Failed:** {len(dry_data['failed_preconditions'])}"
                )
                if dry_data["failed_preconditions"]:
                    for fc in dry_data["failed_preconditions"]:
                        st.error(f"{fc['check_name']}: {fc['message']}")

        # D. Approval (strictly separated from execution!)
        st.markdown("**D. Explicit Human Approval (Single-Use, Hash-Bound)**")
        a_col1, a_col2 = st.columns(2)
        with a_col1:
            op_label = st.text_input(
                "Operator Label (Local Unauthenticated)", value="oncall_engineer"
            )
        with a_col2:
            phrase_input = st.text_input(
                f"Confirmation Phrase (must be exact: APPROVE PLAN {sel_plan_id})",
                value="",
                placeholder=f"APPROVE PLAN {sel_plan_id}",
            )
        if st.button("Authorize Plan Approval"):
            try:
                appr = approve_recovery_plan_for_ui(
                    sel_plan_id,
                    operator_label=op_label,
                    approval_phrase=phrase_input,
                )
                st.success(f"Approved `{sel_plan_id}` as `{appr.approval_id}`.")
                st.rerun()
            except Exception as exc:
                st.error(f"Approval blocked: {exc}")

        # E. Execution (separate user action, checks approval/hash/expiry/revalidation)
        st.markdown("**E. Execute Approved Recovery Plan**")
        exec_btn_disabled = str(prow["plan_status"]) != "APPROVED"
        if exec_btn_disabled:
            st.caption("Execution is locked until Plan Status becomes `APPROVED`.")
        if st.button("Execute Approved Plan", disabled=exec_btn_disabled):
            try:
                ex_res = execute_recovery_plan_for_ui(sel_plan_id, operator_label=op_label)
                st.session_state["active_recovery_exec_id"] = ex_res.execution_id
                if ex_res.execution_status.value == "COMPLETED":
                    st.success(
                        f"Execution `{ex_res.execution_id}` COMPLETED "
                        f"(Reconciliation={ex_res.reconciliation_status.value})."
                    )
                else:
                    st.error(
                        f"Execution `{ex_res.execution_id}` ended with "
                        f"`{ex_res.execution_status.value}`: {ex_res.error_message}"
                    )
                st.rerun()
            except Exception as exc:
                st.error(f"Execution blocked: {exc}")

    # Step-by-step details for executions
    execs_df = snapshot.recovery_executions
    if not execs_df.empty:
        ex_ids = execs_df["execution_id"].tolist()
        sel_ex_id = st.selectbox("Inspect Recovery Execution Steps & Validation", ex_ids, index=0)
        ex_detail = get_recovery_execution_detail(sel_ex_id)
        if ex_detail:
            if ex_detail.get("steps"):
                st.dataframe(
                    pd.DataFrame(ex_detail["steps"])[
                        ["step_index", "step_name", "status", "details", "completed_at"]
                    ],
                    width="stretch",
                    hide_index=True,
                )
            if ex_detail.get("validation_results"):
                st.json(ex_detail["validation_results"], expanded=False)

    # F. RESTORE AND REPLAY
    st.subheader("F. Restore Previous Valid Versions & Replay Catalog")
    ds_choices = (
        snapshot.lineage_datasets["Dataset ID"].tolist()
        if not snapshot.lineage_datasets.empty
        else ["silver.orders", "silver.customers", "gold.daily_revenue"]
    )
    sel_ver_ds = st.selectbox("Inspect Restorable Versions for Dataset", ds_choices, index=0)
    ver_rows = get_recovery_versions_for_ui(sel_ver_ds)
    if ver_rows:
        v_df = pd.DataFrame(
            [
                {
                    "Version ID": v["dataset_version_id"],
                    "Status": v["version_status"],
                    "Rows": v["record_count"],
                    "Fingerprint": v.get("content_fingerprint") or "-",
                    "Restorable": "YES" if v["restorable"] else "NO",
                    "Artifact Integrity": v["artifact_note"],
                    "Created (UTC)": str(v["created_timestamp"])[:19],
                }
                for v in ver_rows
            ]
        )
        st.dataframe(v_df, width="stretch", hide_index=True)

    # G. RECOVERY AUDIT
    st.subheader("G. Recovery Audit Trail")
    t1, t2, t3, t4 = st.tabs(["Plan History", "Approvals", "Artifacts & Backups", "Audit Events"])
    with t1:
        if plans_df.empty:
            st.caption("No recovery plans stored yet.")
        else:
            st.dataframe(
                plans_df[
                    [
                        "plan_id",
                        "incident_id",
                        "recovery_action",
                        "affected_pipeline",
                        "plan_status",
                        "risk_level",
                        "generated_timestamp",
                    ]
                ],
                width="stretch",
                hide_index=True,
            )
    with t2:
        appr_df = snapshot.recovery_approvals
        if appr_df.empty:
            st.caption("No approvals recorded yet.")
        else:
            st.dataframe(appr_df, width="stretch", hide_index=True)
    with t3:
        art_df = snapshot.recovery_artifacts
        if art_df.empty:
            st.caption("No backups or archived recovery snapshots yet.")
        else:
            st.dataframe(art_df, width="stretch", hide_index=True)
    with t4:
        aud_df = snapshot.recovery_audit_events
        if aud_df.empty:
            st.caption("No recovery audit events recorded yet.")
        else:
            st.dataframe(
                aud_df[
                    [
                        "event_id",
                        "event_type",
                        "incident_id",
                        "plan_id",
                        "actor_label",
                        "from_state",
                        "to_state",
                        "created_timestamp",
                    ]
                ],
                width="stretch",
                hide_index=True,
            )
