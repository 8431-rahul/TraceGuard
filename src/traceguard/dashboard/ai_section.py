"""Streamlit Section H — AI Incident Intelligence UI (Local Ollama + Hybrid RAG)."""

from __future__ import annotations

from typing import Any

import pandas as pd
import plotly.express as px
import streamlit as st

from traceguard.dashboard.data_service import (
    DashboardSnapshot,
    collect_incident_evidence_for_ui,
    get_ai_investigation_detail,
    get_recovery_advisory_for_ui,
    run_ai_investigation_for_ui,
    run_rag_evaluation_for_ui,
)


def _render_findings_panel(
    report: dict[str, Any],
    *,
    validation_status: str | None = None,
    warnings: list[str] | None = None,
    header_caption: str | None = None,
) -> None:
    if header_caption:
        st.caption(header_caption)
    if validation_status:
        if validation_status == "PASSED":
            st.success(f"Verification Status: {validation_status}")
        else:
            st.warning(f"Verification Status: {validation_status}")
    if warnings:
        st.warning("Verification Warnings:\n- " + "\n- ".join(warnings))

    st.info(f"**Investigation Summary:** {report.get('investigation_summary', '')}")

    c_facts, c_hyp = st.columns(2)
    with c_facts:
        st.markdown("**Confirmed Facts**")
        facts = report.get("confirmed_facts") or []
        if not facts:
            st.caption("No confirmed facts asserted.")
        else:
            for f in facts:
                eids = ", ".join(f.get("evidence_ids") or [])
                st.markdown(f"- {f.get('claim')} (`{eids}`)")
    with c_hyp:
        st.markdown("**Root Cause Hypotheses**")
        hyps = report.get("root_cause_hypotheses") or []
        if not hyps:
            st.caption("No root cause hypotheses proposed.")
        else:
            for h in hyps:
                sup = ", ".join(h.get("supporting_evidence") or []) or "-"
                miss = ", ".join(h.get("missing_evidence") or []) or "none"
                st.markdown(
                    f"- **[{h.get('confidence', 'LOW')}]** {h.get('hypothesis')} "
                    f"(support=`{sup}`, missing=`{miss}`)"
                )

    c_cf, c_imp = st.columns(2)
    with c_cf:
        st.markdown("**Contributing Factors**")
        cfs = report.get("contributing_factors") or []
        if not cfs:
            st.caption("None identified.")
        else:
            for cf in cfs:
                eids = ", ".join(cf.get("evidence_ids") or [])
                st.markdown(f"- {cf.get('factor')} (`{eids}`)")
    with c_imp:
        st.markdown("**Downstream Impact (Phase 3 Aligned)**")
        imps = report.get("downstream_impact") or []
        if not imps:
            st.caption("No downstream impact findings highlighted.")
        else:
            for im in imps:
                st.markdown(
                    f"- **{im.get('asset_id')}**: `{im.get('impact_classification')}` "
                    f"({im.get('operational_status')}) — {im.get('details')}"
                )

    c_chk, c_unk = st.columns(2)
    with c_chk:
        st.markdown("**Recommended Read-Only Checks**")
        chks = report.get("recommended_checks") or []
        if not chks:
            st.caption("None suggested.")
        else:
            for ch in chks:
                st.markdown(f"- {ch.get('action')} — _{ch.get('rationale')}_")
    with c_unk:
        st.markdown("**Unknowns & Missing Evidence**")
        unks = report.get("unknowns") or []
        if not unks:
            st.caption("None noted.")
        else:
            for u in unks:
                st.markdown(f"- {u}")

    refs = report.get("evidence_references") or []
    st.caption(f"Cited Evidence References: {', '.join(refs) if refs else 'None'}")


def render_ai_section(snapshot: DashboardSnapshot) -> None:
    """Render Section H — AI Incident Intelligence cleanly inside Streamlit."""
    st.header("H. AI Incident Intelligence (Local RAG — Read-Only)")
    st.caption(
        "Read-only local root-cause investigation using Ollama (`qwen3:4b` & `nomic-embed-text`) "
        "and SQLite FTS5 + NumPy hybrid retrieval over operational metadata, logs, and lineage."
    )

    ai_stat = snapshot.ai_service_status
    idx_sum = snapshot.ai_index_summary
    inv_df = snapshot.ai_investigations

    # A. AI SERVICE STATUS
    st.subheader("A. AI Service Status")
    last_completed = (
        inv_df[inv_df["investigation_status"] == "COMPLETED"]
        if not inv_df.empty
        else pd.DataFrame()
    )
    last_ok_ts = (
        str(last_completed.iloc[0]["created_timestamp"])[:19]
        if not last_completed.empty
        else "NONE"
    )
    last_failed = (
        inv_df[inv_df["investigation_status"].isin(["UNAVAILABLE", "VALIDATION_FAILED", "FAILED"])]
        if not inv_df.empty
        else pd.DataFrame()
    )

    s1, s2, s3, s4, s5 = st.columns(5)
    s1.metric("Ollama Availability", "ONLINE" if ai_stat.available else "UNAVAILABLE")
    s2.metric(
        f"LLM ({ai_stat.configured_llm_model})",
        "INSTALLED" if ai_stat.llm_installed else "MISSING",
    )
    s3.metric(
        f"Embed ({ai_stat.configured_embedding_model})",
        "INSTALLED" if ai_stat.embedding_installed else "MISSING",
    )
    s4.metric(
        "Indexed Docs / Chunks", f"{idx_sum['indexed_documents']} / {idx_sum['total_chunks']}"
    )
    s5.metric("Last Successful AI Request", last_ok_ts)

    if not ai_stat.available or not ai_stat.llm_installed or not ai_stat.embedding_installed:
        st.warning(ai_stat.status_message)
        if ai_stat.manual_install_hint:
            st.code(ai_stat.manual_install_hint, language="powershell")
    if not last_failed.empty:
        latest_err = str(last_failed.iloc[0].get("error_message") or "")
        if latest_err:
            st.caption(f"Latest recorded AI service error: {latest_err[:220]}")

    # B. INCIDENT SELECTION
    st.subheader("B. Incident Selection")
    inc_df = snapshot.incidents
    if inc_df.empty:
        st.info(
            "No operational incidents recorded yet. Run `traceguard run-all --fault null_spike`."
        )
        return

    inc_ids = inc_df["incident_id"].tolist()
    selected_inc_id = st.selectbox("Select Incident for AI Investigation", inc_ids, index=0)
    inc_row = inc_df[inc_df["incident_id"] == selected_inc_id].iloc[0]

    b1, b2, b3, b4, b5 = st.columns(5)
    b1.metric("Severity", str(inc_row["severity"]))
    b2.metric("Status", str(inc_row["incident_status"]))
    b3.metric("Pipeline", str(inc_row["pipeline_name"]))
    b4.metric("Run ID", str(inc_row["run_id"]))
    b5.metric("Type", str(inc_row["incident_type"]))
    st.caption(f"Recorded Incident Description: {inc_row['description']}")
    adv = get_recovery_advisory_for_ui(selected_inc_id)
    if adv is not None:
        rec_act = adv.proposed_action.value if adv.proposed_action else "INSPECT_FURTHER"
        st.info(
            f"Read-Only AI Advisory (`{adv.source_investigation_id}`): "
            f"suggested allowlisted option `{rec_act}` — {adv.rationale}"
        )

    lin_df = snapshot.lineage_incident_impacts
    if not lin_df.empty:
        rel_imp = lin_df[lin_df["incident_id"] == selected_inc_id]
        if not rel_imp.empty:
            st.dataframe(
                rel_imp[
                    [
                        "impacted_asset_id",
                        "impacted_asset_type",
                        "operational_status",
                        "impact_classification",
                        "dataset_validity",
                        "preserved_valid_version_id",
                    ]
                ],
                width="stretch",
                hide_index=True,
            )

    # Collect read-only evidence upfront so Evidence Inspector always works even offline!
    evidence_items = collect_incident_evidence_for_ui(selected_inc_id)

    # C. INVESTIGATION INTERFACE & G. FOLLOW-UP CHAT
    st.subheader("C. Investigation Interface & G. Follow-Up Chat")
    default_q = (
        "Why did this pipeline fail, what is the likely root cause, "
        "what downstream assets are impacted, and what should an engineer check next?"
    )
    user_q = st.text_input("Investigation Question (Read-Only)", value=default_q)
    chat_key = f"ai_chat_history_{selected_inc_id}"
    if chat_key not in st.session_state:
        st.session_state[chat_key] = []

    btn_col1, btn_col2 = st.columns([1, 2])
    with btn_col1:
        run_clicked = st.button("Investigate Incident", type="primary", width="stretch")
    with btn_col2:
        follow_up_q = st.text_input(
            "Follow-Up Question (scoped to selected incident evidence)",
            value="",
            placeholder="Ask a follow-up, e.g. 'Did this issue happen before?'",
        )
        followup_clicked = st.button("Ask Follow-Up", width="stretch")

    active_outcome_key = f"ai_latest_outcome_{selected_inc_id}"
    if run_clicked and user_q.strip():
        outcome = run_ai_investigation_for_ui(
            selected_inc_id,
            question=user_q.strip(),
            chat_history=st.session_state[chat_key],
        )
        st.session_state[active_outcome_key] = outcome.model_dump()
        if outcome.report is not None:
            st.session_state[chat_key].append(
                {
                    "question": user_q.strip(),
                    "summary": outcome.report.investigation_summary,
                }
            )
    elif followup_clicked and follow_up_q.strip():
        outcome = run_ai_investigation_for_ui(
            selected_inc_id,
            question=follow_up_q.strip(),
            chat_history=st.session_state[chat_key],
        )
        st.session_state[active_outcome_key] = outcome.model_dump()
        if outcome.report is not None:
            st.session_state[chat_key].append(
                {
                    "question": follow_up_q.strip(),
                    "summary": outcome.report.investigation_summary,
                }
            )

    if st.session_state.get(chat_key):
        st.markdown("**Incident Follow-Up Session History**")
        for turn in st.session_state[chat_key]:
            st.markdown(f"- **Q:** {turn['question']}\n  - **A:** {turn['summary']}")

    # D. INVESTIGATION FINDINGS
    st.subheader("D. Investigation Findings")
    inc_history = (
        inv_df[inv_df["incident_id"] == selected_inc_id]
        if not inv_df.empty
        else pd.DataFrame()
    )

    live_outcome = st.session_state.get(active_outcome_key)
    if live_outcome is not None:
        status_val = live_outcome["investigation_status"]
        if status_val == "COMPLETED" and live_outcome.get("report"):
            ver = live_outcome.get("verification") or {}
            _render_findings_panel(
                live_outcome["report"],
                validation_status=ver.get("validation_status"),
                warnings=ver.get("warnings"),
                header_caption=(
                    f"Fresh investigation `{live_outcome['investigation_id']}` "
                    f"at {str(live_outcome['created_timestamp'])[:19]} UTC "
                    f"({live_outcome['execution_duration']:.2f}s)"
                ),
            )
        else:
            st.error(
                f"Investigation status: {status_val} — "
                f"{live_outcome.get('error_message') or 'Unavailable'}"
            )
    elif not inc_history.empty:
        latest_saved = inc_history.iloc[0]
        if latest_saved.get("structured_response"):
            _render_findings_panel(
                latest_saved["structured_response"],
                validation_status=latest_saved.get("validation_status"),
                warnings=latest_saved.get("verification_warnings"),
                header_caption=(
                    f"Saved historical investigation `{latest_saved['investigation_id']}` "
                    f"recorded at {str(latest_saved['created_timestamp'])[:19]} UTC "
                    "(not a fresh run)."
                ),
            )
        else:
            st.info(
                f"Latest recorded attempt `{latest_saved['investigation_id']}` ended with "
                f"status `{latest_saved['investigation_status']}`."
            )
    else:
        st.info("No AI investigation has been run for this incident yet.")

    # E. EVIDENCE INSPECTOR
    st.subheader("E. Evidence Inspector")
    if not evidence_items:
        st.info("No operational evidence collected for this incident.")
    else:
        ev_by_id = {it["evidence_id"]: it for it in evidence_items}
        ev_labels = [
            f"{it['evidence_id']} — {it['evidence_type']} ({it['source_table_or_file']})"
            for it in evidence_items
        ]
        chosen_lbl = st.selectbox("Inspect Collected Evidence Reference", ev_labels, index=0)
        chosen_eid = chosen_lbl.split(" — ", 1)[0]
        ev_item = ev_by_id[chosen_eid]
        e1, e2, e3, e4 = st.columns(4)
        e1.metric("Evidence ID", ev_item["evidence_id"])
        e2.metric("Evidence Type", ev_item["evidence_type"])
        e3.metric("Source", ev_item["source_table_or_file"])
        e4.metric("Pipeline", ev_item.get("pipeline_name") or "-")
        st.caption(
            f"Record ID: `{ev_item['source_record_id']}` | "
            f"Timestamp: {ev_item.get('event_timestamp') or '-'} | "
            f"Provenance: {ev_item['execution_provenance']} / {ev_item['business_data_provenance']}"
        )
        st.code(ev_item["content"], language="text")

    # F. RAG RETRIEVAL, CONTEXT UTILIZATION & PERFORMANCE PROFILING (PHASE 4.1)
    st.subheader("F. RAG Retrieval, Context & Performance Profiling")
    ret_cfg = snapshot.ai_retrieval_config
    perf_df = snapshot.ai_performance_metrics

    rc1, rc2, rc3, rc4, rc5 = st.columns(5)
    top_lex = ret_cfg.get("top_k_lexical", 12)
    top_sem = ret_cfg.get("top_k_semantic", 12)
    rc1.metric("Top-K Lexical / Semantic", f"{top_lex} / {top_sem}")
    rc2.metric("Final Context Cap", str(ret_cfg.get("final_context_documents", 6)))
    rc3.metric("Context Char Budget", str(ret_cfg.get("context_char_budget", 4500)))
    rc4.metric("FTS5 Lexical Engine", "ENABLED" if idx_sum.get("fts5_enabled") else "FALLBACK")
    if not perf_df.empty:
        latest_p = perf_df.iloc[0]
        rc5.metric("Latest Bottleneck Stage", str(latest_p.get("bottleneck_stage") or "-"))
    else:
        rc5.metric("Latest Bottleneck Stage", "NO RUNS YET")

    if perf_df.empty:
        st.info(
            "No stage-level AI profiling records persisted yet. Run an AI investigation to capture "
            "all 10 stage timings, token throughput, cache hits, and evidence selection stats."
        )
    else:
        latest_p = perf_df.iloc[0]
        m1, m2, m3, m4, m5 = st.columns(5)
        ctx_pct = float(latest_p.get("context_utilization_pct") or 0)
        m1.metric("Context Utilization", f"{ctx_pct:.1f}%")
        m2.metric("Prompt Tokens (Est)", str(int(latest_p.get("prompt_token_estimate") or 0)))
        gen_tok = latest_p.get("generated_token_count")
        m3.metric("Generated Tokens", str(int(gen_tok)) if pd.notna(gen_tok) else "-")
        tps = latest_p.get("tokens_per_second")
        m4.metric("CPU Gen Speed", f"{float(tps):.2f} tok/s" if pd.notna(tps) else "-")
        hits_c = int(latest_p.get("embedding_cache_hits") or 0)
        miss_c = int(latest_p.get("embedding_cache_misses") or 0)
        m5.metric("Embed Cache Hits / Misses", f"{hits_c} / {miss_c}")

        # Stage timing chart & Evidence selection breakdown
        c_stage, c_sel = st.columns(2)
        with c_stage:
            stage_rows = [
                {"Stage": label, "Milliseconds": float(latest_p.get(col) or 0.0)}
                for label, col in [
                    ("Evidence Collection", "evidence_collection_ms"),
                    ("Doc Processing", "document_processing_ms"),
                    ("Embedding Gen", "embedding_generation_ms"),
                    ("Keyword Search (FTS5)", "keyword_retrieval_ms"),
                    ("Vector Search", "vector_retrieval_ms"),
                    ("Ranking", "ranking_ms"),
                    ("Context Build", "context_construction_ms"),
                    ("LLM Generation", "llm_generation_ms"),
                    ("Validation", "response_validation_ms"),
                ]
            ]
            st_df = pd.DataFrame(stage_rows)
            fig_stage = px.bar(
                st_df,
                x="Milliseconds",
                y="Stage",
                orientation="h",
                title=f"Stage Latency Breakdown ({latest_p['investigation_id']})",
            )
            fig_stage.update_layout(height=300, margin=dict(l=10, r=10, t=35, b=10))
            st.plotly_chart(fig_stage, width="stretch")

        with c_sel:
            st.markdown("**Evidence Selection Breakdown (Latest Run)**")
            sel_dict = latest_p.get("selection_breakdown") or {}
            if isinstance(sel_dict, dict) and sel_dict:
                sel_df = pd.DataFrame(
                    [{"DocumentType": k, "SelectedChunks": v} for k, v in sel_dict.items()]
                )
                st.dataframe(sel_df, width="stretch", hide_index=True)
            st.caption(
                f"Retrieved={int(latest_p.get('retrieved_documents_count') or 0)} | "
                f"Selected={int(latest_p.get('selected_chunks_count') or 0)} | "
                f"Dropped={int(latest_p.get('dropped_chunks_count') or 0)} | "
                f"LLM Latency={float(latest_p.get('llm_generation_ms') or 0.0):.1f}ms | "
                f"Total={float(latest_p.get('total_investigation_ms') or 0.0):.1f}ms"
            )

    # G. INVESTIGATION HISTORY WITH DURATION
    st.subheader("G. Investigation History")
    if inc_history.empty:
        st.info("No prior saved investigations for this incident.")
    else:
        hist_display = pd.DataFrame(
            {
                "Investigation ID": inc_history["investigation_id"],
                "Status": inc_history["investigation_status"],
                "Validation": inc_history["validation_status"].fillna("-"),
                "Model": inc_history["model_name"],
                "Duration (s)": inc_history["execution_duration"].round(2),
                "Bottleneck": (
                    inc_history["bottleneck_stage"].fillna("-")
                    if "bottleneck_stage" in inc_history.columns
                    else "-"
                ),
                "Prompt Toks": (
                    inc_history["prompt_token_estimate"].fillna(0).astype(int)
                    if "prompt_token_estimate" in inc_history.columns
                    else 0
                ),
                "Timestamp (UTC)": inc_history["created_timestamp"].str.slice(0, 19),
                "Question": inc_history["user_question"],
            }
        )
        st.dataframe(hist_display, width="stretch", hide_index=True)

        reopen_id = st.selectbox(
            "Reopen Saved Historical Investigation",
            inc_history["investigation_id"].tolist(),
            index=0,
        )
        if st.button("Load Selected Historical Report"):
            detail = get_ai_investigation_detail(reopen_id)
            if detail and detail.get("structured_response"):
                _render_findings_panel(
                    detail["structured_response"],
                    validation_status=detail.get("validation_status"),
                    warnings=detail.get("verification_warnings"),
                    header_caption=(
                        f"Historical report `{reopen_id}` saved at "
                        f"{str(detail['created_timestamp'])[:19]} UTC."
                    ),
                )
                if detail.get("evidence_rows"):
                    st.dataframe(
                        pd.DataFrame(detail["evidence_rows"])[
                            [
                                "retrieval_rank",
                                "evidence_id",
                                "evidence_type",
                                "source_reference",
                                "rrf_score",
                                "inclusion_reason",
                            ]
                        ],
                        width="stretch",
                        hide_index=True,
                    )
            elif detail:
                st.warning(
                    f"Saved investigation `{reopen_id}` has status "
                    f"`{detail['investigation_status']}`: {detail.get('error_message')}"
                )

    # H. RAG EVALUATION RESULTS (OFFLINE DETERMINISTIC vs LIVE OLLAMA)
    st.subheader("H. RAG Evaluation (Offline Deterministic vs Live Model)")
    ev_c1, ev_c2 = st.columns(2)
    with ev_c1:
        st.markdown("**Offline Deterministic Evaluation (Synthetic Scenarios)**")
        if st.button("Run Offline RAG Benchmark"):
            run_rag_evaluation_for_ui(use_live_ollama=False)
            st.rerun()
        if not snapshot.ai_eval_offline:
            st.caption("No offline RAG evaluation stored yet. Run `traceguard ai evaluate`.")
        else:
            ev_off = snapshot.ai_eval_offline[0]
            o1, o2, o3, o4 = st.columns(4)
            o1.metric("Recall@K", f"{float(ev_off['avg_recall_at_k']):.3f}")
            o2.metric("Precision@K", f"{float(ev_off['avg_precision_at_k']):.3f}")
            o3.metric("Citation Valid", f"{float(ev_off['avg_citation_validity_rate']):.3f}")
            o4.metric("Filter Acc", f"{float(ev_off['incident_filtering_accuracy']):.3f}")
            st.caption(
                f"Run `{ev_off['evaluation_id']}` at {str(ev_off['evaluated_at'])[:19]} UTC "
                f"({ev_off['scenario_count']} scenarios, "
                f"schema_valid={ev_off['schema_validity_rate']:.3f}, "
                f"unsupported={ev_off['avg_unsupported_claim_rate']:.3f})"
            )
            if ev_off.get("scenarios"):
                st.dataframe(pd.DataFrame(ev_off["scenarios"]), width="stretch", hide_index=True)

    with ev_c2:
        st.markdown("**Live Local Model Evaluation (Optional Real LLM)**")
        if st.button("Run Live Model RAG Evaluation (Slow CPU)"):
            run_rag_evaluation_for_ui(use_live_ollama=True)
            st.rerun()
        if not snapshot.ai_eval_live:
            st.info(
                "No live LLM evaluation recorded yet. Run optional benchmark via "
                "`traceguard ai evaluate --live` when Ollama is running."
            )
        else:
            ev_live = snapshot.ai_eval_live[0]
            l1, l2, l3, l4 = st.columns(4)
            l1.metric("Recall@K", f"{float(ev_live['avg_recall_at_k']):.3f}")
            l2.metric("Precision@K", f"{float(ev_live['avg_precision_at_k']):.3f}")
            l3.metric("Citation Valid", f"{float(ev_live['avg_citation_validity_rate']):.3f}")
            l4.metric("Avg Dur (s)", f"{float(ev_live['avg_duration_seconds']):.1f}s")
            st.caption(
                f"Run `{ev_live['evaluation_id']}` (`{ev_live['model_name']}`) at "
                f"{str(ev_live['evaluated_at'])[:19]} UTC ({ev_live['scenario_count']} scenarios, "
                f"schema_valid={ev_live['schema_validity_rate']:.3f}, "
                f"unsupported={ev_live['avg_unsupported_claim_rate']:.3f})"
            )
            if ev_live.get("scenarios"):
                st.dataframe(pd.DataFrame(ev_live["scenarios"]), width="stretch", hide_index=True)
