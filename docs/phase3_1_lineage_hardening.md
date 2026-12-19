# TraceGuard Phase 3.1 — Lineage Semantics & OpenLineage Conformance Hardening

Phase 3.1 resolves two subtle semantic and schema-conformance issues identified after Phase 3 without altering existing Phase 1–3 databases or requiring external infrastructure.

---

## 1. OpenLineage Conformance Hardening

### Issues Corrected in `src/traceguard/lineage/openlineage.py`

1. **Custom Facet Naming**: Replaced camelCase `traceguardMetadata` and `traceguardVersion` with properly prefixed snake-case facet keys **`traceguard_metadata`** (on `run.facets`) and **`traceguard_version`** (on `inputs[].facets` and `outputs[].facets`).
2. **Mandatory `_producer` and `_schemaURL` Fields**: Every custom facet now includes both mandatory BaseFacet fields:
   - `_producer`: `"urn:traceguard:lineage:3.1.0"` (valid RFC 3986 URN avoiding unresolvable synthetic domain URLs).
   - `_schemaURL`: Versioned OpenLineage `2-0-2` facet base schema URLs (`https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunFacet` for `traceguard_metadata`, and `https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetFacet` for `traceguard_version`).
3. **Preserved Standard Envelope & Facets**: Every emitted `START`, `COMPLETE`, and `FAIL` event includes `eventType`, `eventTime`, `producer`, `schemaURL` (`https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent`), `run` (`runId` UUIDv5), `job` (`namespace`, `name`), `inputs`, `outputs`, `SchemaDatasetFacet` (`1-1-1`), `OutputStatisticsOutputDatasetFacet` (`1-0-2`), and `ErrorMessageRunFacet` (`1-0-1` on `FAIL`).
4. **Offline JSON Schema Validation**: Bundled `src/traceguard/lineage/schemas/openlineage_2_0_2.json` locally and wired `validate_openlineage_event()` (powered by `jsonschema.Draft202012Validator` + `FormatChecker`) directly into `OpenLineageEmitter.emit_event()`. Validation runs strictly offline with zero network calls.

*Scope Note*: Emitted events conform offline to TraceGuard's bundled OpenLineage `2-0-2` `RunEvent` and facet schema definitions for local auditability without a remote Marquez server.

---

## 2. Separating Operational Failures, Dataset Validity & Data Impact

Phase 3 initially risked treating blocked downstream pipeline failures (`DEPENDENCY_BLOCKED`) as `CONFIRMED_IMPACTED`. Phase 3.1 strictly separates three independent axes in `ImpactAnalyzer`, `LineageImpactItem`, `lineage_incident_impacts`, CLI output, and the Streamlit dashboard:

| Axis | Values | Semantics |
| :--- | :--- | :--- |
| **Operational Impact (`operational_status`)** | `PIPELINE_FAILED`, `DEPENDENCY_BLOCKED`, `OUTPUT_NOT_REFRESHED`, `OPERATIONAL_NORMAL`, `NONE` | Execution outcome: whether a pipeline failed directly, was skipped because upstream failed, or left an output unrefreshed. |
| **Dataset Validity (`dataset_validity` / `version_status`)** | `VALID`, `INVALID`, `PARTIAL`, `QUARANTINED` | Actual recorded quality/integrity state of a dataset version in `lineage_dataset_versions`. |
| **Data Impact Classification (`impact_classification`)** | `POTENTIALLY_IMPACTED`, `CONFIRMED_IMPACTED`, `VALIDATED_RECOVERED`, `UNKNOWN_IMPACT` | Evidence-backed conclusion about downstream data health. |

### Resulting Behavior Across Lifecycle Stages

1. **Upstream Quality Failure (e.g., `duplicate_burst` or `null_spike` on `orders_ingestion`)**:
   - `bronze.orders`: Written before Silver gate fails with `version_status = INVALID` $\rightarrow$ **`CONFIRMED_IMPACTED`** (concrete invalid dataset version evidence).
   - `silver.orders`: Quality gate blocks Silver overwrite; earlier `v1` `VALID` version remains preserved on disk $\rightarrow$ **`operational_status = OUTPUT_NOT_REFRESHED`**, `dataset_validity = VALID`, `is_stale = True`, `preserved_valid_version_id = v1`, **`impact_classification = POTENTIALLY_IMPACTED`**.
2. **Blocked Downstream Pipeline (`daily_revenue_mart` & `gold.daily_revenue`)**:
   - `daily_revenue_mart`: Skipped (`blocked_by: ['orders_ingestion']`) $\rightarrow$ **`operational_status = DEPENDENCY_BLOCKED`**, **`impact_classification = POTENTIALLY_IMPACTED`** (blocked execution alone does not prove downstream corruption).
   - `gold.daily_revenue`: Not refreshed; previous `v1` `VALID` Gold file preserved $\rightarrow$ **`operational_status = OUTPUT_NOT_REFRESHED`**, `dataset_validity = VALID`, `is_stale = True`, `preserved_valid_version_id = v1`, **`impact_classification = POTENTIALLY_IMPACTED`**.
3. **Clean Replay & Recovery**:
   - Subsequent successful run passes quality validation checks (`0` `FAIL` checks) and writes new `VALID` versions (`v3`) $\rightarrow$ downstream assets transition cleanly to **`operational_status = OPERATIONAL_NORMAL`**, `is_stale = False`, **`impact_classification = VALIDATED_RECOVERED`**.
