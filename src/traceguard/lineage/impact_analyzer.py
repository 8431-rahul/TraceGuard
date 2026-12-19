"""Intelligent downstream impact analysis and incident-lineage association."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import Any

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.column_lineage import ColumnLineageService
from traceguard.lineage.graph import LineageGraph, strip_node_prefix
from traceguard.lineage.models import (
    ImpactClassification,
    LineageImpactItem,
    LineageImpactSnapshot,
    LineageIncidentImpactRecord,
    OperationalImpactStatus,
    VersionStatus,
)
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.metadata.repository import MetadataRepository


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _snapshot_id(root_type: str, root_id: str, root_run_id: str | None) -> str:
    seed = f"{root_type}|{root_id}|{root_run_id or 'latest'}"
    return f"imp-{hashlib.sha256(seed.encode()).hexdigest()[:12]}"


def _impact_rec_id(incident_id: str, asset_id: str, asset_type: str) -> str:
    seed = f"{incident_id}|{asset_id}|{asset_type}"
    return f"incimp-{hashlib.sha256(seed.encode()).hexdigest()[:12]}"


class ImpactAnalyzer:
    """Computes evidence-backed downstream impact across datasets, columns, and runs."""

    def __init__(
        self,
        config: TraceGuardConfig,
        lineage_repo: LineageMetadataRepository,
        meta_repo: MetadataRepository | None = None,
    ) -> None:
        self.config = config
        self.lineage_repo = lineage_repo
        self.meta_repo = meta_repo or MetadataRepository(config.storage.metadata_db)
        self.col_service = ColumnLineageService(config, lineage_repo)

    def _has_failed_quality_checks(
        self,
        run_id: str | None,
        *,
        dataset_short_name: str | None = None,
    ) -> bool:
        if not run_id:
            return False
        checks = self.meta_repo.list_quality_results(run_id=run_id, limit=100)
        for c in checks:
            if dataset_short_name and str(c.get("dataset_name") or "") != dataset_short_name:
                continue
            if str(c.get("check_status") or "") == "FAIL":
                return True
        return False

    def _classify_dataset_impact(
        self,
        dataset_id: str,
        *,
        latest_version: dict[str, Any] | None,
        preserved_valid_version: dict[str, Any] | None,
        producer_run: dict[str, Any] | None,
        incident_ts: str | None,
        root_run_id: str | None,
        dependency_origin: str,
    ) -> tuple[OperationalImpactStatus, str | None, bool, str | None, ImpactClassification, str]:
        """Separate operational status, dataset validity, staleness, and impact classification."""
        preserved_id = (
            str(preserved_valid_version["dataset_version_id"])
            if preserved_valid_version is not None
            else None
        )
        ver_status = (
            str(latest_version.get("version_status") or "")
            if latest_version is not None
            else None
        )

        if dependency_origin not in {"DECLARED", "OBSERVED", "DECLARED_AND_OBSERVED", "MIXED"}:
            return (
                OperationalImpactStatus.NONE,
                ver_status,
                False,
                preserved_id,
                ImpactClassification.UNKNOWN_IMPACT,
                "Dependency edge origin is unverified.",
            )

        prod_status = str(producer_run.get("execution_status") or "") if producer_run else ""
        prod_ts = str(producer_run.get("start_timestamp") or "") if producer_run else ""
        prod_run_id = str(producer_run.get("run_id") or "") if producer_run else ""
        prod_meta = (
            producer_run.get("execution_metadata_dict") or {}
            if producer_run is not None
            else {}
        )
        producer_blocked = bool(prod_meta.get("blocked_by"))
        producer_failed = prod_status == "FAILED" and (
            incident_ts is None or prod_ts >= incident_ts or prod_run_id == root_run_id
        )

        if latest_version is not None:
            ver_ts = str(latest_version.get("created_timestamp") or "")
            ver_id = str(latest_version.get("dataset_version_id") or "")
            ver_run_id = str(latest_version.get("producing_run_id") or "")

            # 1. Confirmed data integrity failure requires invalid/partial/quarantined version
            #    (or confirmed quality failure on that version) within the failure window.
            if ver_status in {
                VersionStatus.INVALID.value,
                VersionStatus.QUARANTINED.value,
                VersionStatus.PARTIAL.value,
            }:
                same_run = bool(root_run_id and ver_run_id == root_run_id)
                if same_run or incident_ts is None or ver_ts >= incident_ts:
                    op_stat = (
                        OperationalImpactStatus.DEPENDENCY_BLOCKED
                        if producer_blocked
                        else (
                            OperationalImpactStatus.PIPELINE_FAILED
                            if producer_failed
                            else OperationalImpactStatus.NONE
                        )
                    )
                    msg = (
                        f"Confirmed dataset integrity issue: version {ver_id} for "
                        f"'{dataset_id}' has validity {ver_status}"
                    )
                    if preserved_id:
                        msg += f" (prior VALID version {preserved_id} preserved)."
                    else:
                        msg += "."
                    return (
                        op_stat,
                        ver_status,
                        False,
                        preserved_id,
                        ImpactClassification.CONFIRMED_IMPACTED,
                        msg,
                    )

            # 2. Validated recovery requires subsequent SUCCESS run + passing quality checks + VALID
            if ver_status == VersionStatus.VALID.value and incident_ts and ver_ts > incident_ts:
                ver_checks_failed = self._has_failed_quality_checks(ver_run_id)
                ver_run_ok = True
                if ver_run_id:
                    vrun = self.meta_repo.get_run(ver_run_id)
                    ver_run_ok = (vrun is not None) and (
                        str(vrun.get("execution_status") or "") in {"SUCCESS", "WARNING"}
                    )
                if ver_run_ok and not ver_checks_failed:
                    return (
                        OperationalImpactStatus.OPERATIONAL_NORMAL,
                        ver_status,
                        False,
                        preserved_id,
                        ImpactClassification.VALIDATED_RECOVERED,
                        f"Validated recovery: run {ver_run_id} passed quality checks and "
                        f"produced VALID version {ver_id} at {ver_ts}.",
                    )

            # 3. Producing pipeline failed or was blocked WITHOUT emitting a new version:
            #    existing VALID dataset remains preserved on disk, but is potentially stale.
            if producer_failed and ver_run_id != prod_run_id:
                reason = (
                    "blocked due to upstream failure"
                    if producer_blocked
                    else "failed before emitting output"
                )
                return (
                    OperationalImpactStatus.OUTPUT_NOT_REFRESHED,
                    ver_status,
                    True,
                    preserved_id,
                    ImpactClassification.POTENTIALLY_IMPACTED,
                    f"Output not refreshed (may be stale): producing pipeline "
                    f"'{producer_run['pipeline_name']}' {reason}. Preserved prior VALID "
                    f"version {ver_id}; no downstream corruption proven.",
                )

            return (
                OperationalImpactStatus.NONE,
                ver_status,
                False,
                preserved_id,
                ImpactClassification.POTENTIALLY_IMPACTED,
                f"Connected downstream asset; version {ver_id} ({ver_status}) predates or "
                "shows no confirmed quality failure for this trigger.",
            )

        if producer_failed:
            return (
                OperationalImpactStatus.OUTPUT_NOT_REFRESHED,
                None,
                True,
                preserved_id,
                ImpactClassification.POTENTIALLY_IMPACTED,
                f"Output not refreshed: producing pipeline '{producer_run['pipeline_name']}' "
                "failed with no prior VALID version recorded.",
            )

        return (
            OperationalImpactStatus.NONE,
            None,
            False,
            preserved_id,
            ImpactClassification.POTENTIALLY_IMPACTED,
            "Downstream dependency exists, but no runtime dataset version has been produced "
            "yet to confirm impact or recovery.",
        )

    def _classify_pipeline_impact(
        self,
        pipeline_name: str,
        *,
        latest_run: dict[str, Any] | None,
        incident_ts: str | None,
    ) -> tuple[OperationalImpactStatus, ImpactClassification, str]:
        if latest_run is None:
            return (
                OperationalImpactStatus.NONE,
                ImpactClassification.POTENTIALLY_IMPACTED,
                f"Downstream pipeline '{pipeline_name}' depends on root asset "
                "(no recorded runs yet).",
            )

        run_status = str(latest_run.get("execution_status") or "")
        run_ts = str(latest_run.get("start_timestamp") or "")
        run_id = str(latest_run.get("run_id") or "")
        exec_meta = latest_run.get("execution_metadata_dict") or {}
        is_blocked = bool(exec_meta.get("blocked_by"))

        if run_status == "FAILED" and (incident_ts is None or run_ts >= incident_ts):
            if is_blocked:
                blocked_by = ", ".join(str(x) for x in exec_meta.get("blocked_by", []))
                return (
                    OperationalImpactStatus.DEPENDENCY_BLOCKED,
                    ImpactClassification.POTENTIALLY_IMPACTED,
                    f"Operational failure (DEPENDENCY_BLOCKED): run {run_id} for "
                    f"'{pipeline_name}' was skipped due to upstream failure ({blocked_by}). "
                    "Blocked execution does not confirm downstream data corruption.",
                )
            failed_quality = self._has_failed_quality_checks(run_id)
            if failed_quality:
                return (
                    OperationalImpactStatus.PIPELINE_FAILED,
                    ImpactClassification.CONFIRMED_IMPACTED,
                    f"Operational & quality failure: '{pipeline_name}' run {run_id} failed "
                    "quality validation checks.",
                )
            return (
                OperationalImpactStatus.PIPELINE_FAILED,
                ImpactClassification.POTENTIALLY_IMPACTED,
                f"Operational failure (PIPELINE_FAILED): '{pipeline_name}' run {run_id} "
                "ended FAILED without quality-check proof of downstream corruption.",
            )

        if run_status in {"SUCCESS", "WARNING"} and incident_ts and run_ts > incident_ts:
            failed_quality = self._has_failed_quality_checks(run_id)
            if not failed_quality:
                return (
                    OperationalImpactStatus.OPERATIONAL_NORMAL,
                    ImpactClassification.VALIDATED_RECOVERED,
                    f"Validated recovery: '{pipeline_name}' completed run {run_id} "
                    f"({run_status}) with passing quality checks after {incident_ts}.",
                )

        return (
            OperationalImpactStatus.NONE,
            ImpactClassification.POTENTIALLY_IMPACTED,
            f"Pipeline '{pipeline_name}' consumes upstream outputs; no confirmed "
            "downstream failure recorded for this trigger.",
        )

    def _resolve_root(
        self,
        *,
        dataset_id: str | None = None,
        pipeline_name: str | None = None,
        run_id: str | None = None,
        incident_id: str | None = None,
        column_id: str | None = None,
    ) -> dict[str, Any]:
        if incident_id:
            inc = next(
                (
                    i
                    for i in self.meta_repo.list_incidents(limit=1000)
                    if i["incident_id"] == incident_id
                ),
                None,
            )
            if inc is None:
                raise ValueError(f"Incident not found: {incident_id}")
            ev = inc.get("evidence") if isinstance(inc.get("evidence"), dict) else {}
            return {
                "root_asset_id": incident_id,
                "root_asset_type": "INCIDENT",
                "graph_anchor": f"pipeline:{inc['pipeline_name']}",
                "root_pipeline": inc["pipeline_name"],
                "root_run_id": inc["run_id"],
                "incident_id": incident_id,
                "incident_ts": inc["observed_at"],
                "column_scope": None,
                "execution_provenance": str(
                    ev.get(
                        "execution_provenance",
                        self.config.anomaly_config.provenance.execution_observation_provenance.value,
                    )
                ),
                "business_data_provenance": str(
                    ev.get(
                        "business_data_provenance",
                        self.config.anomaly_config.provenance.business_data_provenance.value,
                    )
                ),
            }

        if run_id:
            lrun = self.lineage_repo.get_lineage_run_by_run_id(run_id)
            pruns = self.meta_repo.list_runs(limit=1000)
            prun = next((r for r in pruns if r["run_id"] == run_id), None)
            if lrun is None and prun is None:
                raise ValueError(f"Pipeline run not found: {run_id}")
            pname = str(lrun["pipeline_name"] if lrun else prun["pipeline_name"])
            obs_ts = str(
                (lrun["execution_start"] if lrun else prun["start_timestamp"]) or _utc_now()
            )
            default_exec_prov = (
                self.config.anomaly_config.provenance.execution_observation_provenance.value
            )
            return {
                "root_asset_id": run_id,
                "root_asset_type": "RUN",
                "graph_anchor": f"pipeline:{pname}",
                "root_pipeline": pname,
                "root_run_id": run_id,
                "incident_id": None,
                "incident_ts": obs_ts,
                "column_scope": None,
                "execution_provenance": (
                    lrun["execution_provenance"] if lrun else default_exec_prov
                ),
                "business_data_provenance": (
                    lrun["business_data_provenance"]
                    if lrun
                    else self.config.anomaly_config.provenance.business_data_provenance.value
                ),
            }

        if column_id:
            if ":" in column_id:
                ds_part, col_part = column_id.split(":", 1)
            elif column_id.count(".") >= 2:
                parts = column_id.split(".")
                ds_part = ".".join(parts[:2])
                col_part = ".".join(parts[2:])
            else:
                raise ValueError(
                    "Column identifier must look like '<dataset_id>:<column_name>' "
                    "(e.g. 'silver.orders:transaction_amount')."
                )
            return {
                "root_asset_id": f"{ds_part}:{col_part}",
                "root_asset_type": "COLUMN",
                "graph_anchor": f"dataset:{ds_part}",
                "root_pipeline": None,
                "root_run_id": None,
                "incident_id": None,
                "incident_ts": None,
                "column_scope": (ds_part, col_part),
                "execution_provenance": (
                    self.config.anomaly_config.provenance.execution_observation_provenance.value
                ),
                "business_data_provenance": (
                    self.config.anomaly_config.provenance.business_data_provenance.value
                ),
            }

        if dataset_id:
            return {
                "root_asset_id": dataset_id,
                "root_asset_type": "DATASET",
                "graph_anchor": f"dataset:{strip_node_prefix(dataset_id)}",
                "root_pipeline": None,
                "root_run_id": None,
                "incident_id": None,
                "incident_ts": None,
                "column_scope": None,
                "execution_provenance": (
                    self.config.anomaly_config.provenance.execution_observation_provenance.value
                ),
                "business_data_provenance": (
                    self.config.anomaly_config.provenance.business_data_provenance.value
                ),
            }

        if pipeline_name:
            return {
                "root_asset_id": pipeline_name,
                "root_asset_type": "PIPELINE",
                "graph_anchor": f"pipeline:{strip_node_prefix(pipeline_name)}",
                "root_pipeline": strip_node_prefix(pipeline_name),
                "root_run_id": None,
                "incident_id": None,
                "incident_ts": None,
                "column_scope": None,
                "execution_provenance": (
                    self.config.anomaly_config.provenance.execution_observation_provenance.value
                ),
                "business_data_provenance": (
                    self.config.anomaly_config.provenance.business_data_provenance.value
                ),
            }

        raise ValueError(
            "Provide one of dataset_id, pipeline_name, run_id, incident_id, or column_id."
        )

    def analyze(
        self,
        *,
        dataset_id: str | None = None,
        pipeline_name: str | None = None,
        run_id: str | None = None,
        incident_id: str | None = None,
        column_id: str | None = None,
        persist_snapshot: bool = True,
    ) -> LineageImpactSnapshot:
        """Analyze downstream lineage impact with evidence-backed status classifications."""
        root = self._resolve_root(
            dataset_id=dataset_id,
            pipeline_name=pipeline_name,
            run_id=run_id,
            incident_id=incident_id,
            column_id=column_id,
        )
        graph = LineageGraph.from_repository(self.lineage_repo)
        anchor = str(root["graph_anchor"])
        downstream_items = graph.downstream(anchor)

        latest_runs_by_pipe: dict[str, dict[str, Any]] = {}
        for r in self.meta_repo.list_runs(limit=500):
            latest_runs_by_pipe.setdefault(str(r["pipeline_name"]), r)
        datasets_by_id = {d["dataset_id"]: d for d in self.lineage_repo.list_datasets()}

        # Exclude quarantine sinks from downstream business impact counts unless explicitly root
        direct_downstream_datasets: list[str] = []
        transitive_downstream_datasets: list[str] = []
        affected_pipelines: list[str] = []
        affected_business_outputs: list[str] = []
        dependency_paths: list[str] = []
        impacted_items: list[LineageImpactItem] = []
        historical_versions: list[dict[str, Any]] = []
        seen_versions: set[str] = set()

        # Check root dataset's own version history if applicable
        if root["root_asset_type"] == "DATASET":
            for v in self.lineage_repo.list_dataset_versions(root["root_asset_id"], limit=25):
                if v["dataset_version_id"] not in seen_versions:
                    seen_versions.add(v["dataset_version_id"])
                    historical_versions.append(v)

        incident_ts: str | None = root["incident_ts"]
        max_depth = 0

        for item in downstream_items:
            node_type = str(item["node_type"])
            label = str(item["label"])
            hop_depth = int(item["dataset_hop_depth"])
            max_depth = max(max_depth, hop_depth)

            paths = graph.find_paths(anchor, str(item["node_id"]), max_paths=5)
            path_str = (
                paths[0]["formatted_path"]
                if paths
                else " -> ".join(item["path"])
            )
            if path_str not in dependency_paths:
                dependency_paths.append(path_str)

            if node_type == "PIPELINE":
                affected_pipelines.append(label)
                op_stat, classification, explanation = self._classify_pipeline_impact(
                    label,
                    latest_run=latest_runs_by_pipe.get(label),
                    incident_ts=incident_ts,
                )
                impacted_items.append(
                    LineageImpactItem(
                        asset_id=label,
                        asset_type="PIPELINE",
                        operational_status=op_stat,
                        impact_classification=classification,
                        dependency_origin=str(item["path_origin"]),
                        impact_depth=hop_depth,
                        dependency_path=path_str,
                        explanation=explanation,
                    )
                )
                continue

            # Dataset node
            if str(item["relationship_type"]) == "QUARANTINES":
                continue

            ds_meta = datasets_by_id.get(label, {})
            is_business = bool(
                ds_meta.get("business_output") or ds_meta.get("storage_layer") == "GOLD"
            )
            min_ds_depth = 1 if anchor.startswith("pipeline:") else 1
            if hop_depth <= min_ds_depth and label not in direct_downstream_datasets:
                direct_downstream_datasets.append(label)
            elif label not in transitive_downstream_datasets:
                transitive_downstream_datasets.append(label)

            if is_business and label not in affected_business_outputs:
                affected_business_outputs.append(label)

            versions = self.lineage_repo.list_dataset_versions(label, limit=10)
            for v in versions:
                if v["dataset_version_id"] not in seen_versions:
                    seen_versions.add(v["dataset_version_id"])
                    historical_versions.append(v)

            latest_ver = versions[0] if versions else None
            preserved_valid = self.lineage_repo.get_latest_valid_version(label)
            producer_edges = graph.direct_parents(f"dataset:{label}")
            producer_run = (
                latest_runs_by_pipe.get(producer_edges[0].pipeline_name)
                if producer_edges
                else None
            )
            (
                op_stat,
                ds_validity,
                is_stale,
                preserved_id,
                classification,
                explanation,
            ) = self._classify_dataset_impact(
                label,
                latest_version=latest_ver,
                preserved_valid_version=preserved_valid,
                producer_run=producer_run,
                incident_ts=incident_ts,
                root_run_id=root["root_run_id"],
                dependency_origin=str(item["path_origin"]),
            )
            asset_type = "BUSINESS_OUTPUT" if is_business else "DATASET"
            impacted_items.append(
                LineageImpactItem(
                    asset_id=label,
                    asset_type=asset_type,
                    operational_status=op_stat,
                    dataset_validity=ds_validity,
                    is_stale=is_stale,
                    preserved_valid_version_id=preserved_id,
                    impact_classification=classification,
                    dependency_origin=str(item["path_origin"]),
                    impact_depth=hop_depth,
                    dependency_path=path_str,
                    latest_version_id=(
                        str(latest_ver["dataset_version_id"]) if latest_ver else None
                    ),
                    latest_version_status=(
                        str(latest_ver["version_status"]) if latest_ver else None
                    ),
                    explanation=explanation,
                )
            )

        # Affected columns downstream from root column or root dataset
        affected_columns: list[str] = []
        if root["column_scope"] is not None:
            src_ds, src_col = root["column_scope"]
            trace = self.col_service.trace_column_lineage(
                dataset_id=src_ds, column_name=src_col, direction="downstream"
            )
            for m in trace["downstream_mappings"]:
                col_ref = f"{m['target_dataset']}.{m['target_column']} ({m['transformation_type']})"
                if col_ref not in affected_columns:
                    affected_columns.append(col_ref)
        else:
            root_ds_ids: list[str] = []
            if root["root_asset_type"] == "DATASET":
                root_ds_ids = [str(root["root_asset_id"])]
            elif root["root_pipeline"]:
                pdef = self.config.lineage_config.pipelines.get(str(root["root_pipeline"]))
                if pdef is not None:
                    root_ds_ids = list(pdef.inputs)

            for rds in root_ds_ids:
                ds_info = datasets_by_id.get(rds, {})
                cols = list(ds_info.get("detected_columns") or [])
                if not cols:
                    cols = sorted(
                        {
                            str(m["source_column"])
                            for m in self.lineage_repo.list_column_mappings(dataset_id=rds)
                            if m["source_dataset"] == rds
                        }
                    )
                for col_name in cols:
                    trace = self.col_service.trace_column_lineage(
                        dataset_id=rds, column_name=col_name, direction="downstream"
                    )
                    for m in trace["downstream_mappings"]:
                        col_ref = (
                            f"{m['target_dataset']}.{m['target_column']} "
                            f"({m['transformation_type']})"
                        )
                        if col_ref not in affected_columns:
                            affected_columns.append(col_ref)

        now = _utc_now()
        snapshot = LineageImpactSnapshot(
            snapshot_id=_snapshot_id(
                str(root["root_asset_type"]),
                str(root["root_asset_id"]),
                root["root_run_id"],
            ),
            root_asset_id=str(root["root_asset_id"]),
            root_asset_type=str(root["root_asset_type"]),
            root_run_id=root["root_run_id"],
            incident_id=root["incident_id"],
            direct_downstream_datasets=direct_downstream_datasets,
            transitive_downstream_datasets=transitive_downstream_datasets,
            affected_pipelines=affected_pipelines,
            affected_business_outputs=affected_business_outputs,
            affected_columns=affected_columns,
            historical_versions=historical_versions,
            dependency_paths=dependency_paths,
            max_impact_depth=max_depth,
            impacted_items=impacted_items,
            execution_provenance=str(root["execution_provenance"]),
            business_data_provenance=str(root["business_data_provenance"]),
            created_at=now,
        )
        if persist_snapshot:
            self.lineage_repo.save_impact_snapshot(snapshot)
        return snapshot

    def associate_incident_with_impact(
        self,
        incident: dict[str, Any],
    ) -> LineageImpactSnapshot:
        """Analyze downstream impact for an incident and save idempotent associations."""
        snapshot = self.analyze(incident_id=str(incident["incident_id"]), persist_snapshot=True)
        run_inputs = self.lineage_repo.list_run_inputs(str(incident["run_id"]))
        observed_at = str(incident["observed_at"])

        records: list[LineageIncidentImpactRecord] = []
        for item in snapshot.impacted_items:
            point_ver = (
                self.lineage_repo.get_version_at_or_before(item.asset_id, observed_at)
                if item.asset_type in {"DATASET", "BUSINESS_OUTPUT"}
                else None
            )
            chosen_ver_id = (
                str(point_ver["dataset_version_id"])
                if point_ver is not None
                else item.latest_version_id
            )
            extra_ctx = (
                f" Root inputs={[r['dataset_id'] for r in run_inputs]}."
                if run_inputs
                else ""
            )
            records.append(
                LineageIncidentImpactRecord(
                    impact_record_id=_impact_rec_id(
                        str(incident["incident_id"]),
                        item.asset_id,
                        item.asset_type,
                    ),
                    snapshot_id=snapshot.snapshot_id,
                    incident_id=str(incident["incident_id"]),
                    root_pipeline_name=str(incident["pipeline_name"]),
                    root_run_id=str(incident["run_id"]),
                    impacted_asset_id=item.asset_id,
                    impacted_asset_type=item.asset_type,
                    operational_status=item.operational_status,
                    dataset_validity=item.dataset_validity,
                    is_stale=item.is_stale,
                    preserved_valid_version_id=item.preserved_valid_version_id,
                    impact_classification=item.impact_classification,
                    dependency_origin=item.dependency_origin,
                    impact_depth=item.impact_depth,
                    dependency_path=item.dependency_path,
                    dataset_version_id=chosen_ver_id,
                    explanation=f"{item.explanation}{extra_ctx}",
                    execution_provenance=snapshot.execution_provenance,
                    business_data_provenance=snapshot.business_data_provenance,
                    created_at=snapshot.created_at,
                )
            )
        self.lineage_repo.save_incident_impacts(records)
        return snapshot

    def sync_all_existing_incident_impacts(self) -> int:
        """Associate existing incidents without recorded impacts cleanly and idempotently."""
        existing = {r["incident_id"] for r in self.lineage_repo.list_incident_impacts(limit=2000)}
        synced = 0
        for inc in self.meta_repo.list_incidents(limit=500):
            if inc["incident_id"] in existing:
                continue
            self.associate_incident_with_impact(inc)
            synced += 1
        return synced
