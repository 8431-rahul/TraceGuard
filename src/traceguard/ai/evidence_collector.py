"""Operational evidence collection across SQLite metadata, logs, configs, and docs."""

from __future__ import annotations

import json
from collections import deque
from datetime import UTC, datetime
from typing import Any

from traceguard.ai.models import DocumentType, EvidenceItem
from traceguard.ai.redaction import redact_text
from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.graph import LineageGraph
from traceguard.metadata.ai_repository import AIMetadataRepository
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.ml_repository import AnomalyMetadataRepository
from traceguard.metadata.repository import MetadataRepository


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _parse_iso_safe(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(str(ts))
    except ValueError:
        return None


class IncidentEvidenceCollector:
    """Collects verified operational evidence from TraceGuard tables and files."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.meta_repo = MetadataRepository(config.storage.metadata_db)
        self.ml_repo = AnomalyMetadataRepository(config.storage.metadata_db)
        self.lineage_repo = LineageMetadataRepository(config.storage.metadata_db)
        self.ai_repo = AIMetadataRepository(config.storage.metadata_db)
        self.redaction_cfg = config.ai_config.redaction

    def _next_id(self, seq: int) -> str:
        return f"E{seq:03d}"

    def _redact(self, text: str) -> str:
        return redact_text(text, self.redaction_cfg)

    def _stream_relevant_log_lines(
        self,
        *,
        pipeline_names: set[str],
        run_ids: set[str],
        center_ts: str | None,
    ) -> list[dict[str, Any]]:
        """Stream trailing lines of logs/traceguard.log without loading whole history."""
        log_path = self.config.storage.logs_dir / "traceguard.log"
        if not log_path.is_file():
            return []

        max_lines = self.config.ai_config.safety.max_log_lines_scanned
        tail_lines: deque[str] = deque(maxlen=max_lines)
        with log_path.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if line.strip():
                    tail_lines.append(line.strip())

        center_dt = _parse_iso_safe(center_ts)
        matched: list[dict[str, Any]] = []
        for raw in tail_lines:
            try:
                entry = json.loads(raw)
            except json.JSONDecodeError:
                continue
            p_name = str(entry.get("pipeline_name") or "")
            r_id = str(entry.get("run_id") or "")
            if r_id in run_ids or p_name in pipeline_names:
                if center_dt is not None:
                    ev_dt = _parse_iso_safe(entry.get("timestamp"))
                    if ev_dt is not None and abs((ev_dt - center_dt).total_seconds()) > 86400 * 7:
                        continue
                matched.append(entry)
        return matched[-15:]

    def _collect_config_items(
        self,
        *,
        start_seq: int,
        pipeline_name: str | None,
        now_iso: str,
    ) -> list[EvidenceItem]:
        items: list[EvidenceItem] = []
        seq = start_seq
        cfg_files = [
            ("pipelines.yaml", self.config.project_root / "config" / "pipelines.yaml"),
            ("quality_rules.yaml", self.config.project_root / "config" / "quality_rules.yaml"),
            ("lineage.yaml", self.config.project_root / "config" / "lineage.yaml"),
            (
                "anomaly_detection.yaml",
                self.config.project_root / "config" / "anomaly_detection.yaml",
            ),
        ]
        for label, path in cfg_files:
            if not path.is_file():
                continue
            text = self._redact(path.read_text(encoding="utf-8", errors="replace"))
            # Keep config evidence focused and compact when a pipeline is specified
            if pipeline_name and label == "pipelines.yaml":
                pcfg = self.config.pipelines_config.pipelines.get(pipeline_name)
                if pcfg is not None:
                    text = (
                        f"Pipeline '{pipeline_name}' config ({label}):\n"
                        + json.dumps(pcfg.model_dump(), indent=2)
                    )
            elif pipeline_name and label == "quality_rules.yaml":
                pcfg = self.config.pipelines_config.pipelines.get(pipeline_name)
                if pcfg and pcfg.dataset_name in self.config.quality_config.datasets:
                    qcfg = self.config.quality_config.datasets[pcfg.dataset_name]
                    text = (
                        f"Quality rules for dataset '{pcfg.dataset_name}' ({label}):\n"
                        + json.dumps(qcfg.model_dump(), indent=2)
                    )
            items.append(
                EvidenceItem(
                    evidence_id=self._next_id(seq),
                    evidence_type=DocumentType.PIPELINE_CONFIGURATION,
                    source_table_or_file=f"config/{label}",
                    source_record_id=label,
                    pipeline_name=pipeline_name,
                    priority_tier=5,
                    content=text[:3000],
                    collected_timestamp=now_iso,
                    metadata={"doc_key": f"config:{label}:{pipeline_name or 'all'}"},
                )
            )
            seq += 1
        return items

    def _collect_doc_items(self, *, start_seq: int, now_iso: str) -> list[EvidenceItem]:
        docs_dir = self.config.project_root / "docs"
        if not docs_dir.is_dir():
            return []
        items: list[EvidenceItem] = []
        seq = start_seq
        for path in sorted(docs_dir.glob("*.md")):
            raw = self._redact(path.read_text(encoding="utf-8", errors="replace"))
            items.append(
                EvidenceItem(
                    evidence_id=self._next_id(seq),
                    evidence_type=DocumentType.APPLICATION_DOCUMENTATION,
                    source_table_or_file=f"docs/{path.name}",
                    source_record_id=path.name,
                    priority_tier=6,
                    content=raw[:4500],
                    collected_timestamp=now_iso,
                    metadata={"doc_key": f"docs:{path.name}"},
                )
            )
            seq += 1
        return items

    def collect_for_incident(self, incident_id: str) -> list[EvidenceItem]:
        """Collect all verified evidence associated with ``incident_id``."""
        incidents = self.meta_repo.list_incidents(limit=1000)
        target = next((i for i in incidents if i["incident_id"] == incident_id), None)
        if target is None:
            raise ValueError(f"Incident not found: {incident_id}")

        now_iso = _utc_now()
        items: list[EvidenceItem] = []
        seq = 1

        pipe_name = str(target["pipeline_name"])
        run_id = str(target["run_id"])
        pcfg_pipe = self.config.pipelines_config.pipelines.get(pipe_name)
        pipe_datasets: list[str] = []
        if pcfg_pipe is not None:
            ds_base = pcfg_pipe.dataset_name
            pipe_datasets.append(ds_base)
            if pcfg_pipe.source_file:
                pipe_datasets.append(f"raw.{ds_base}")
            if pcfg_pipe.bronze_file:
                pipe_datasets.append(f"bronze.{ds_base}")
            if pcfg_pipe.silver_file:
                pipe_datasets.append(f"silver.{ds_base}")
            if pcfg_pipe.gold_file:
                pipe_datasets.append(f"gold.{ds_base}")
        ev_dict = target.get("evidence") if isinstance(target.get("evidence"), dict) else {}
        exec_prov = str(
            ev_dict.get(
                "execution_provenance",
                self.config.anomaly_config.provenance.execution_observation_provenance.value,
            )
        )
        biz_prov = str(
            ev_dict.get(
                "business_data_provenance",
                self.config.anomaly_config.provenance.business_data_provenance.value,
            )
        )

        # A. INCIDENT INFORMATION
        inc_summary = self._redact(
            f"Incident ID: {incident_id}\n"
            f"Pipeline: {pipe_name}\n"
            f"Run ID: {run_id}\n"
            f"Incident Type: {target['incident_type']}\n"
            f"Severity: {target['severity']}\n"
            f"Status: {target['incident_status']}\n"
            f"Observed At (UTC): {target['observed_at']}\n"
            f"Execution Provenance: {exec_prov}\n"
            f"Business Data Provenance: {biz_prov}\n"
            f"Description: {target['description']}\n"
            f"Recorded Evidence Payload: {json.dumps(ev_dict, default=str)}"
        )
        items.append(
            EvidenceItem(
                evidence_id=self._next_id(seq),
                evidence_type=DocumentType.INCIDENT,
                source_table_or_file="incidents",
                source_record_id=incident_id,
                pipeline_name=pipe_name,
                run_id=run_id,
                incident_id=incident_id,
                event_timestamp=str(target["observed_at"]),
                execution_provenance=exec_prov,
                business_data_provenance=biz_prov,
                priority_tier=1,
                content=inc_summary,
                collected_timestamp=now_iso,
                metadata={
                    "doc_key": f"incident:{incident_id}",
                    "dataset_ids": pipe_datasets,
                },
            )
        )
        seq += 1

        # B. PIPELINE EXECUTION INFORMATION (associated run + recent same-pipeline runs)
        all_runs = self.meta_repo.list_runs(limit=200)
        run_rec = self.meta_repo.get_run(run_id)
        if run_rec is not None:
            deps = (
                self.config.pipelines_config.pipelines.get(pipe_name).depends_on
                if pipe_name in self.config.pipelines_config.pipelines
                else []
            )
            upstream_runs = [
                {
                    "pipeline_name": r["pipeline_name"],
                    "run_id": r["run_id"],
                    "status": r["execution_status"],
                    "start_timestamp": r["start_timestamp"],
                    "injected_fault": r.get("injected_fault"),
                }
                for r in all_runs
                if r["pipeline_name"] in deps
            ][:6]
            run_text = self._redact(
                f"Pipeline Run ID: {run_rec['run_id']}\n"
                f"Pipeline: {run_rec['pipeline_name']}\n"
                f"Execution Status: {run_rec['execution_status']}\n"
                f"Start Timestamp (UTC): {run_rec['start_timestamp']}\n"
                f"End Timestamp (UTC): {run_rec.get('end_timestamp')}\n"
                f"Duration Seconds: {run_rec.get('execution_duration')}\n"
                f"Records Read: {run_rec['records_read']}\n"
                f"Records Written: {run_rec['records_written']}\n"
                f"Invalid Records: {run_rec['number_of_invalid_records']}\n"
                f"Null Percentage: {run_rec['null_percentage']}\n"
                f"Duplicate Percentage: {run_rec['duplicate_percentage']}\n"
                f"Schema Fingerprint: {run_rec.get('schema_fingerprint')}\n"
                f"Injected Fault Scenario: {run_rec.get('injected_fault')}\n"
                f"Error Message: {run_rec.get('error_message')}\n"
                f"Execution Metadata: {json.dumps(run_rec.get('execution_metadata_dict', {}))}\n"
                f"Configured Dependencies: {deps}\n"
                f"Recent Upstream Runs: {json.dumps(upstream_runs)}"
            )
            items.append(
                EvidenceItem(
                    evidence_id=self._next_id(seq),
                    evidence_type=DocumentType.PIPELINE_RUN,
                    source_table_or_file="pipeline_runs",
                    source_record_id=run_id,
                    pipeline_name=pipe_name,
                    run_id=run_id,
                    incident_id=incident_id,
                    event_timestamp=str(run_rec["start_timestamp"]),
                    execution_provenance=exec_prov,
                    business_data_provenance=biz_prov,
                    priority_tier=1,
                    content=run_text,
                    collected_timestamp=now_iso,
                    metadata={
                        "doc_key": f"run:{run_id}",
                        "is_target_run": True,
                        "dataset_ids": pipe_datasets,
                    },
                )
            )
            seq += 1

        # Include previous runs on the same pipeline (to answer "previous execution" / "resolved")
        same_pipe_runs = [
            r for r in all_runs if r["pipeline_name"] == pipe_name and r["run_id"] != run_id
        ][:3]
        for prev_r in same_pipe_runs:
            prev_text = self._redact(
                f"Related Execution for {pipe_name}: run_id={prev_r['run_id']}, "
                f"status={prev_r['execution_status']}, start={prev_r['start_timestamp']}, "
                f"end={prev_r.get('end_timestamp')}, duration={prev_r.get('execution_duration')}s, "
                f"read={prev_r['records_read']}, written={prev_r['records_written']}, "
                f"invalid={prev_r['number_of_invalid_records']}, "
                f"null_pct={prev_r['null_percentage']}, dup_pct={prev_r['duplicate_percentage']}, "
                f"fault={prev_r.get('injected_fault')}, error={prev_r.get('error_message')}"
            )
            items.append(
                EvidenceItem(
                    evidence_id=self._next_id(seq),
                    evidence_type=DocumentType.HISTORICAL_RESOLUTION,
                    source_table_or_file="pipeline_runs",
                    source_record_id=str(prev_r["run_id"]),
                    pipeline_name=pipe_name,
                    run_id=str(prev_r["run_id"]),
                    incident_id=incident_id,
                    event_timestamp=str(prev_r["start_timestamp"]),
                    execution_provenance=exec_prov,
                    business_data_provenance=biz_prov,
                    priority_tier=4,
                    content=prev_text,
                    collected_timestamp=now_iso,
                    metadata={
                        "doc_key": f"hist_run:{incident_id}:{prev_r['run_id']}",
                        "prior_status": prev_r["execution_status"],
                        "dataset_ids": pipe_datasets,
                    },
                )
            )
            seq += 1

        # C. DATA QUALITY EVIDENCE
        q_rows = self.meta_repo.list_quality_results(run_id=run_id, limit=100)
        if not q_rows:
            # Check quality failures from upstream blocked pipeline if run was DEPENDENCY_BLOCKED
            if run_rec and (run_rec.get("execution_metadata_dict") or {}).get("upstream_run_ids"):
                for up_pipe, up_run_id in run_rec["execution_metadata_dict"][
                    "upstream_run_ids"
                ].items():
                    q_rows.extend(self.meta_repo.list_quality_results(run_id=up_run_id, limit=50))
        if q_rows:
            failed_q = [q for q in q_rows if q["check_status"] != "PASS"]
            chosen_q = failed_q if failed_q else q_rows[:8]
            q_lines = [
                f"- check={q['check_name']} dataset={q['dataset_name']} status={q['check_status']} "
                f"observed='{q['observed_value']}' expected='{q['expected_value']}' "
                f"failure='{q.get('failure_message')}' run_id={q['run_id']}"
                for q in chosen_q
            ]
            items.append(
                EvidenceItem(
                    evidence_id=self._next_id(seq),
                    evidence_type=DocumentType.QUALITY_RESULT,
                    source_table_or_file="quality_results",
                    source_record_id=run_id,
                    pipeline_name=pipe_name,
                    run_id=run_id,
                    incident_id=incident_id,
                    event_timestamp=str(chosen_q[0]["executed_at"]),
                    execution_provenance=exec_prov,
                    business_data_provenance=biz_prov,
                    priority_tier=1,
                    content=self._redact(
                        f"Data Quality Checks ({len(failed_q)} non-PASS / {len(q_rows)} total):\n"
                        + "\n".join(q_lines)
                    ),
                    collected_timestamp=now_iso,
                    metadata={"doc_key": f"quality:{run_id}", "dataset_ids": pipe_datasets},
                )
            )
            seq += 1

        # D. ML ANOMALY EVIDENCE (Exclude DISABLED detectors; explicitly label ADVISORY_ONLY)
        ml_scores = [
            s
            for s in self.ml_repo.list_anomaly_scores(anomalies_only=False, limit=250)
            if s.get("detector_operational_status") != "DISABLED"
            and (
                s.get("incident_id") == incident_id
                or s.get("source_run_id") == run_id
                or (s.get("pipeline_name") == pipe_name and s.get("is_anomaly") == 1)
            )
        ][:6]
        for sc in ml_scores:
            op_stat = str(sc.get("detector_operational_status") or "ACTIVE")
            advisory_note = (
                " [ADVISORY_ONLY - informational signal only; never triggers automated recovery]"
                if op_stat == "ADVISORY_ONLY"
                else ""
            )
            ml_text = self._redact(
                f"ML Anomaly ID: {sc['anomaly_id']}{advisory_note}\n"
                f"Pipeline: {sc.get('pipeline_name')}, Detector: {sc['detector_name']} "
                f"({op_stat}), Model: {sc['model_version']}\n"
                f"Type: {sc['anomaly_type']}, Severity: {sc['severity']}, "
                f"Score: {sc['anomaly_score']} (threshold={sc['configured_threshold']})\n"
                f"Observed: {sc.get('observed_value')}, Expected: {sc.get('expected_value')}\n"
                f"Source Type: {sc['source_type']}, "
                f"Exec Provenance: {sc.get('execution_provenance')}, "
                f"Business Provenance: {sc.get('business_data_provenance')}\n"
                f"Explanation: {sc['explanation']}"
            )
            items.append(
                EvidenceItem(
                    evidence_id=self._next_id(seq),
                    evidence_type=DocumentType.ML_ANOMALY,
                    source_table_or_file="anomaly_scores",
                    source_record_id=str(sc["anomaly_id"]),
                    pipeline_name=pipe_name,
                    run_id=str(sc.get("source_run_id") or run_id),
                    incident_id=incident_id,
                    event_timestamp=str(sc["detection_timestamp"]),
                    execution_provenance=str(sc.get("execution_provenance") or exec_prov),
                    business_data_provenance=str(sc.get("business_data_provenance") or biz_prov),
                    priority_tier=2 if op_stat == "ACTIVE" else 4,
                    content=ml_text,
                    collected_timestamp=now_iso,
                    metadata={
                        "doc_key": f"ml:{sc['anomaly_id']}",
                        "detector_operational_status": op_stat,
                        "dataset_ids": pipe_datasets,
                    },
                )
            )
            seq += 1

        # E. LINEAGE, VERSIONING & IMPACT EVIDENCE
        run_inputs = self.lineage_repo.list_run_inputs(run_id)
        run_outputs = self.lineage_repo.list_run_outputs(run_id)
        inc_impacts = self.lineage_repo.list_incident_impacts(incident_id=incident_id, limit=50)
        graph = LineageGraph.from_repository(self.lineage_repo)
        upstream_chain = graph.upstream(f"pipeline:{pipe_name}")
        downstream_chain = graph.downstream(f"pipeline:{pipe_name}")

        if run_inputs or run_outputs or inc_impacts or upstream_chain or downstream_chain:
            lin_lines = [
                f"Lineage Summary for pipeline={pipe_name} run_id={run_id}:",
                f"Inputs: {json.dumps(run_inputs, default=str)}",
                f"Outputs: {json.dumps(run_outputs, default=str)}",
                "Upstream Nodes: "
                + ", ".join(f"{u['label']}({u['node_type']})" for u in upstream_chain),
                "Downstream Nodes: "
                + ", ".join(f"{d['label']}({d['node_type']})" for d in downstream_chain),
            ]
            if inc_impacts:
                lin_lines.append("Recorded Downstream Impact Classifications:")
                for imp in inc_impacts:
                    lin_lines.append(
                        f"- asset={imp['impacted_asset_id']} ({imp['impacted_asset_type']}): "
                        f"operational_status={imp.get('operational_status', 'NONE')}, "
                        f"impact_classification={imp['impact_classification']}, "
                        f"dataset_validity={imp.get('dataset_validity')}, "
                        f"is_stale={bool(imp.get('is_stale'))}, "
                        f"preserved_valid_version={imp.get('preserved_valid_version_id')}, "
                        f"path='{imp['dependency_path']}', explanation='{imp['explanation']}'"
                    )
            items.append(
                EvidenceItem(
                    evidence_id=self._next_id(seq),
                    evidence_type=DocumentType.LINEAGE,
                    source_table_or_file="lineage_incident_impacts",
                    source_record_id=incident_id,
                    pipeline_name=pipe_name,
                    run_id=run_id,
                    incident_id=incident_id,
                    event_timestamp=str(target["observed_at"]),
                    execution_provenance=exec_prov,
                    business_data_provenance=biz_prov,
                    priority_tier=1,
                    content=self._redact("\n".join(lin_lines)),
                    collected_timestamp=now_iso,
                    metadata={"doc_key": f"lineage:{incident_id}", "dataset_ids": pipe_datasets},
                )
            )
            seq += 1

        # Dataset Version History for pipeline outputs
        pcfg = self.config.pipelines_config.pipelines.get(pipe_name)
        ds_candidates: list[str] = []
        if pcfg:
            if pcfg.bronze_file:
                ds_candidates.append(f"bronze.{pcfg.dataset_name}")
            if pcfg.silver_file:
                ds_candidates.append(f"silver.{pcfg.dataset_name}")
            if pcfg.gold_file:
                ds_candidates.append(f"gold.{pcfg.dataset_name}")
        for ds_id in ds_candidates:
            vers = self.lineage_repo.list_dataset_versions(ds_id, limit=5)
            if not vers:
                continue
            v_lines = [
                f"- version={v['dataset_version_id']} status={v['version_status']} "
                f"run={v['producing_run_id']} rows={v['record_count']} "
                f"schema_fp={v.get('schema_fingerprint')} created={v['created_timestamp']}"
                for v in vers
            ]
            items.append(
                EvidenceItem(
                    evidence_id=self._next_id(seq),
                    evidence_type=DocumentType.DATASET_VERSION,
                    source_table_or_file="lineage_dataset_versions",
                    source_record_id=ds_id,
                    pipeline_name=pipe_name,
                    run_id=run_id,
                    incident_id=incident_id,
                    event_timestamp=str(vers[0]["created_timestamp"]),
                    execution_provenance=exec_prov,
                    business_data_provenance=biz_prov,
                    priority_tier=2,
                    content=self._redact(f"Version History for {ds_id}:\n" + "\n".join(v_lines)),
                    collected_timestamp=now_iso,
                    metadata={"doc_key": f"versions:{ds_id}"},
                )
            )
            seq += 1

        # F. HISTORICAL EVIDENCE (prior incidents on same pipeline or same incident_type)
        hist_incidents = [
            i
            for i in incidents
            if i["incident_id"] != incident_id
            and (
                i["pipeline_name"] == pipe_name
                or i["incident_type"] == target["incident_type"]
            )
        ][:5]
        for h_inc in hist_incidents:
            prior_invs = self.ai_repo.list_investigations(
                incident_id=str(h_inc["incident_id"]), limit=1
            )
            prior_summary = (
                prior_invs[0]["structured_response"].get("investigation_summary")
                if prior_invs and isinstance(prior_invs[0].get("structured_response"), dict)
                else None
            )
            h_text = self._redact(
                f"Historical Incident {h_inc['incident_id']}: pipeline={h_inc['pipeline_name']}, "
                f"type={h_inc['incident_type']}, severity={h_inc['severity']}, "
                f"status={h_inc['incident_status']}, observed={h_inc['observed_at']}, "
                f"description={h_inc['description']}"
                + (f"\nPrior AI Investigation Summary: {prior_summary}" if prior_summary else "")
            )
            items.append(
                EvidenceItem(
                    evidence_id=self._next_id(seq),
                    evidence_type=DocumentType.HISTORICAL_RESOLUTION,
                    source_table_or_file="incidents",
                    source_record_id=str(h_inc["incident_id"]),
                    pipeline_name=str(h_inc["pipeline_name"]),
                    run_id=str(h_inc["run_id"]),
                    incident_id=incident_id,
                    event_timestamp=str(h_inc["observed_at"]),
                    execution_provenance=exec_prov,
                    business_data_provenance=biz_prov,
                    priority_tier=3,
                    content=h_text,
                    collected_timestamp=now_iso,
                    metadata={"doc_key": f"hist_incident:{h_inc['incident_id']}"},
                )
            )
            seq += 1

        # G. FILE-BASED LOGS, CONFIGS, AND DOCS
        related_pipes = {pipe_name} | {
            str(d["label"]) for d in downstream_chain if d["node_type"] == "PIPELINE"
        }
        related_runs = {run_id} | {str(r["run_id"]) for r in same_pipe_runs[:2]}
        log_entries = self._stream_relevant_log_lines(
            pipeline_names=related_pipes,
            run_ids=related_runs,
            center_ts=str(target["observed_at"]),
        )
        if log_entries:
            log_text = "\n".join(json.dumps(le, default=str) for le in log_entries)
            items.append(
                EvidenceItem(
                    evidence_id=self._next_id(seq),
                    evidence_type=DocumentType.LOG_EVENT,
                    source_table_or_file="logs/traceguard.log",
                    source_record_id=run_id,
                    pipeline_name=pipe_name,
                    run_id=run_id,
                    incident_id=incident_id,
                    event_timestamp=str(log_entries[-1].get("timestamp") or now_iso),
                    execution_provenance=exec_prov,
                    business_data_provenance=biz_prov,
                    priority_tier=2,
                    content=self._redact(
                        f"Filtered Structured Log Events ({len(log_entries)} entries):\n{log_text}"
                    ),
                    collected_timestamp=now_iso,
                    metadata={"doc_key": f"log:{incident_id}"},
                )
            )
            seq += 1

        items.extend(
            self._collect_config_items(start_seq=seq, pipeline_name=pipe_name, now_iso=now_iso)
        )
        seq = len(items) + 1
        items.extend(self._collect_doc_items(start_seq=seq, now_iso=now_iso))
        return items

    def collect_workspace_documents(self) -> list[EvidenceItem]:
        """Collect normalized operational documents across workspace for ``traceguard ai index``."""
        now_iso = _utc_now()
        collected: list[EvidenceItem] = []
        seen_keys: set[str] = set()

        def _add_unique(item: EvidenceItem) -> None:
            key = str(
                item.metadata.get("doc_key")
                or f"{item.evidence_type}:{item.source_record_id}"
            )
            if key in seen_keys:
                return
            seen_keys.add(key)
            item_copy = item.model_copy(
                update={"evidence_id": f"E{len(collected) + 1:03d}"}
            )
            collected.append(item_copy)

        for inc in self.meta_repo.list_incidents(limit=100):
            for ev in self.collect_for_incident(str(inc["incident_id"])):
                _add_unique(ev)

        if not collected:
            # Index recent runs, configs, and docs even when 0 incidents exist yet
            for r in self.meta_repo.list_runs(limit=30):
                txt = self._redact(
                    f"Pipeline Run {r['run_id']} ({r['pipeline_name']}): "
                    f"status={r['execution_status']}, read={r['records_read']}, "
                    f"written={r['records_written']}, error={r.get('error_message')}"
                )
                _add_unique(
                    EvidenceItem(
                        evidence_id="E000",
                        evidence_type=DocumentType.PIPELINE_RUN,
                        source_table_or_file="pipeline_runs",
                        source_record_id=str(r["run_id"]),
                        pipeline_name=str(r["pipeline_name"]),
                        run_id=str(r["run_id"]),
                        event_timestamp=str(r["start_timestamp"]),
                        content=txt,
                        collected_timestamp=now_iso,
                        metadata={"doc_key": f"run:{r['run_id']}"},
                    )
                )
            for ev in self._collect_config_items(start_seq=1, pipeline_name=None, now_iso=now_iso):
                _add_unique(ev)
            for ev in self._collect_doc_items(start_seq=1, now_iso=now_iso):
                _add_unique(ev)
        return collected
