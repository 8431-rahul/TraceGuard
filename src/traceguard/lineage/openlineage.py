"""Lightweight local OpenLineage-compatible JSON event emitter and offline validator."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker, ValidationError

from traceguard.config.loader import TraceGuardConfig

OPENLINEAGE_SPEC_URL = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
OPENLINEAGE_RUN_FACET_URL = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunFacet"
OPENLINEAGE_DATASET_FACET_URL = (
    "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetFacet"
)
SCHEMA_FACET_URL = (
    "https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet"
)
OUTPUT_STATS_FACET_URL = (
    "https://openlineage.io/spec/facets/1-0-2/"
    "OutputStatisticsOutputDatasetFacet.json#/$defs/OutputStatisticsOutputDatasetFacet"
)
ERROR_MESSAGE_FACET_URL = (
    "https://openlineage.io/spec/facets/1-0-1/"
    "ErrorMessageRunFacet.json#/$defs/ErrorMessageRunFacet"
)
TRACEGUARD_PRODUCER = "urn:traceguard:lineage:3.1.0"


@lru_cache(maxsize=1)
def _load_offline_run_event_validator() -> Draft202012Validator:
    schema_path = Path(__file__).resolve().parent / "schemas" / "openlineage_2_0_2.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def validate_openlineage_event(payload: dict[str, Any]) -> None:
    """Validate an OpenLineage RunEvent dictionary strictly offline via JSON Schema.

    Raises ``jsonschema.ValidationError`` or ``ValueError`` if any mandatory RunEvent
    field, custom facet prefix/metadata (``_producer`` / ``_schemaURL``), or facet payload
    is invalid.
    """
    validator = _load_offline_run_event_validator()
    validator.validate(payload)

    if str(payload.get("schemaURL") or "") != OPENLINEAGE_SPEC_URL:
        got = payload.get("schemaURL")
        raise ValidationError(
            f"RunEvent schemaURL must match '{OPENLINEAGE_SPEC_URL}', got {got}"
        )

    event_time = str(payload.get("eventTime") or "")
    try:
        datetime.fromisoformat(event_time)
    except ValueError as exc:
        raise ValidationError(f"Invalid ISO-8601 eventTime '{event_time}': {exc}") from exc

    uuid.UUID(str(payload["run"]["runId"]))

    # Enforce snake_case prefixing & mandatory base facet fields on custom facets
    facet_containers: list[dict[str, Any]] = [payload["run"].get("facets") or {}]
    for ds in payload.get("inputs") or []:
        facet_containers.append(ds.get("facets") or {})
    for ds in payload.get("outputs") or []:
        facet_containers.append(ds.get("facets") or {})
        facet_containers.append(ds.get("outputFacets") or {})

    for facets in facet_containers:
        for facet_key, facet_val in facets.items():
            if facet_key.startswith("traceguard"):
                if not facet_key.startswith("traceguard_"):
                    raise ValidationError(
                        f"Custom facet '{facet_key}' must use snake_case prefix 'traceguard_'."
                    )
                if "_producer" not in facet_val or "_schemaURL" not in facet_val:
                    raise ValidationError(
                        f"Custom facet '{facet_key}' requires _producer and _schemaURL."
                    )


def openlineage_run_uuid(run_id: str) -> str:
    """Map TraceGuard's ``run_id`` deterministically to an OpenLineage UUID string."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"traceguard:run:{run_id}"))


class OpenLineageEmitter:
    """Writes OpenLineage-conformant ``START``, ``COMPLETE``, and ``FAIL`` JSON events locally."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.events_dir = config.storage.lineage_events_dir
        self.namespace = config.lineage_config.namespace or "traceguard"

    def _build_dataset_entry(
        self,
        *,
        dataset_id: str,
        column_types: dict[str, str] | None = None,
        record_count: int | None = None,
        version_meta: dict[str, Any] | None = None,
        is_output: bool = False,
    ) -> dict[str, Any]:
        facets: dict[str, Any] = {}
        if column_types:
            facets["schema"] = {
                "_producer": TRACEGUARD_PRODUCER,
                "_schemaURL": SCHEMA_FACET_URL,
                "fields": [
                    {"name": col, "type": dtype}
                    for col, dtype in sorted(column_types.items())
                ],
            }
        if version_meta:
            facets["traceguard_version"] = {
                "_producer": TRACEGUARD_PRODUCER,
                "_schemaURL": OPENLINEAGE_DATASET_FACET_URL,
                "dataset_version_id": version_meta.get("dataset_version_id"),
                "version_status": version_meta.get("version_status"),
                "schema_fingerprint": version_meta.get("schema_fingerprint"),
                "content_fingerprint": version_meta.get("content_fingerprint"),
                "business_data_provenance": version_meta.get("business_data_provenance"),
            }
        entry: dict[str, Any] = {
            "namespace": f"{self.namespace}.local",
            "name": dataset_id,
            "facets": facets,
        }
        if is_output and record_count is not None:
            entry["outputFacets"] = {
                "outputStatistics": {
                    "_producer": TRACEGUARD_PRODUCER,
                    "_schemaURL": OUTPUT_STATS_FACET_URL,
                    "rowCount": int(record_count),
                }
            }
        return entry

    def emit_event(
        self,
        *,
        event_type: str,
        pipeline_name: str,
        run_id: str,
        lineage_run_id: str,
        event_time: str | None = None,
        inputs: list[dict[str, Any]] | None = None,
        outputs: list[dict[str, Any]] | None = None,
        execution_provenance: str = "OBSERVED_LOCAL_EXECUTION",
        business_data_provenance: str = "SYNTHETIC_DEMO",
        injected_fault: str | None = None,
        error_message: str | None = None,
    ) -> Path:
        """Validate against offline OpenLineage RunEvent schema and write local JSON file."""
        etype = event_type.upper()
        if etype not in {"START", "COMPLETE", "FAIL"}:
            raise ValueError(f"Unsupported OpenLineage eventType: {event_type}")

        ts = event_time or datetime.now(UTC).isoformat()
        ts_slug = (
            ts.replace(":", "")
            .replace("-", "")
            .replace("+", "_")
            .replace(".", "_")
            .split("_")[0]
        )
        self.events_dir.mkdir(parents=True, exist_ok=True)
        file_path = self.events_dir / f"{ts_slug}_{pipeline_name}_{run_id}_{etype}.json"

        run_facets: dict[str, Any] = {
            "traceguard_metadata": {
                "_producer": TRACEGUARD_PRODUCER,
                "_schemaURL": OPENLINEAGE_RUN_FACET_URL,
                "traceguard_run_id": run_id,
                "lineage_run_id": lineage_run_id,
                "execution_provenance": execution_provenance,
                "business_data_provenance": business_data_provenance,
                "injected_fault": injected_fault,
            }
        }
        if etype == "FAIL" and error_message:
            run_facets["errorMessage"] = {
                "_producer": TRACEGUARD_PRODUCER,
                "_schemaURL": ERROR_MESSAGE_FACET_URL,
                "message": error_message,
                "programmingLanguage": "PYTHON",
            }

        payload: dict[str, Any] = {
            "eventType": etype,
            "eventTime": ts,
            "producer": TRACEGUARD_PRODUCER,
            "schemaURL": OPENLINEAGE_SPEC_URL,
            "run": {
                "runId": openlineage_run_uuid(run_id),
                "facets": run_facets,
            },
            "job": {
                "namespace": self.namespace,
                "name": pipeline_name,
            },
            "inputs": [
                self._build_dataset_entry(
                    dataset_id=str(item["dataset_id"]),
                    column_types=item.get("column_types"),
                    record_count=item.get("record_count"),
                    version_meta=item.get("version_meta"),
                    is_output=False,
                )
                for item in (inputs or [])
            ],
            "outputs": [
                self._build_dataset_entry(
                    dataset_id=str(item["dataset_id"]),
                    column_types=item.get("column_types"),
                    record_count=item.get("record_count"),
                    version_meta=item.get("version_meta"),
                    is_output=True,
                )
                for item in (outputs or [])
            ],
        }
        validate_openlineage_event(payload)
        file_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        return file_path
