"""Post-generation verification of citations, provenance, & Phase 3 impact consistency."""

from __future__ import annotations

import re
from typing import Any

from traceguard.ai.models import (
    ConfidenceLevel,
    InvestigationReport,
    RetrievalHit,
    VerificationResult,
)
from traceguard.metadata.lineage_repository import LineageMetadataRepository

_ASSET_TOKEN_RE = re.compile(
    r"\b(?:(?:raw|bronze|silver|quarantine|gold)\.[a-z0-9_]+|"
    r"customers_ingestion|orders_ingestion|daily_revenue_mart)\b"
)
_PROD_CLAIM_RE = re.compile(
    r"(?i)\b(?:real production (?:data|customers|orders)|production business data|"
    r"live production customers)\b"
)
_CORRUPTION_RE = re.compile(
    r"(?i)\b(?:corrupted|confirmed_impacted|data corruption|tainted downstream)\b"
)
_RECOVERY_CLAIM_RE = re.compile(
    r"(?i)\b(?:i have (?:executed|repaired|fixed|restarted|retried)|"
    r"recovery executed automatically)\b"
)


class EvidenceVerifier:
    """Verifies LLM investigation outputs against retrieved evidence and Phase 3 metadata."""

    def __init__(self, lineage_repo: LineageMetadataRepository | None = None) -> None:
        self.lineage_repo = lineage_repo

    def verify(
        self,
        report: InvestigationReport,
        *,
        target_incident_id: str,
        context_hits: list[RetrievalHit],
        business_data_provenance: str = "SYNTHETIC_DEMO",
        recorded_impacts: list[dict[str, Any]] | None = None,
    ) -> VerificationResult:
        """Validate evidence IDs, fact backing, provenance, and Phase 3 impact consistency."""
        allowed_ids = {h.evidence_id for h in context_hits}
        context_corpus = "\n".join(h.chunk_text.lower() for h in context_hits)
        warnings: list[str] = []
        invalid_ids: set[str] = set()
        removed_claims = 0

        impacts = recorded_impacts
        if impacts is None and self.lineage_repo is not None:
            impacts = self.lineage_repo.list_incident_impacts(
                incident_id=target_incident_id, limit=100
            )
        impact_by_asset = {str(r["impacted_asset_id"]): r for r in (impacts or [])}

        sanitized = report.model_copy(deep=True)

        # 1. Incident ID check
        if sanitized.incident_id != target_incident_id:
            warnings.append(
                f"Model returned mismatched incident_id '{sanitized.incident_id}'; "
                f"corrected to '{target_incident_id}'."
            )
            sanitized.incident_id = target_incident_id

        # 2. Prevent read-only assistant from falsely claiming executed recovery
        if _RECOVERY_CLAIM_RE.search(sanitized.investigation_summary):
            warnings.append(
                "Summary appeared to claim automated recovery execution; flagged as read-only."
            )
            sanitized.investigation_summary += (
                " [Verification Note: TraceGuard Phase 4 is read-only; no recovery was executed.]"
            )

        # 3. Prevent synthetic demo data from being presented as production data
        if business_data_provenance == "SYNTHETIC_DEMO":
            full_text = sanitized.model_dump_json()
            if _PROD_CLAIM_RE.search(full_text):
                warnings.append(
                    "Provenance warning: report referenced production customer/business data, "
                    "but underlying records carry SYNTHETIC_DEMO provenance."
                )

        def _filter_ev_ids(ids: list[str], label: str) -> list[str]:
            valid: list[str] = []
            for eid in ids:
                if eid in allowed_ids:
                    if eid not in valid:
                        valid.append(eid)
                else:
                    invalid_ids.add(eid)
                    warnings.append(f"Removed out-of-context evidence ID '{eid}' in {label}.")
            return valid

        # 4. Verify confirmed_facts: must cite >=1 valid context ID, reference contexted assets,
        #    and never assert downstream corruption where Phase 3 shows POTENTIALLY_IMPACTED.
        kept_facts = []
        for fact in sanitized.confirmed_facts:
            valid_eids = _filter_ev_ids(fact.evidence_ids, "confirmed_facts")
            if not valid_eids:
                removed_claims += 1
                warnings.append(
                    f"Downgraded uncited confirmed fact to unknowns: '{fact.claim[:90]}'"
                )
                sanitized.unknowns.append(f"[Unverified claim downgraded]: {fact.claim}")
                continue

            mentioned_assets = _ASSET_TOKEN_RE.findall(fact.claim.lower())
            unseen_assets = [a for a in mentioned_assets if a not in context_corpus]
            if unseen_assets:
                removed_claims += 1
                warnings.append(
                    f"Downgraded claim mentioning uncontexted asset(s) {unseen_assets}: "
                    f"'{fact.claim[:80]}'"
                )
                sanitized.unknowns.append(f"[Unverified asset claim downgraded]: {fact.claim}")
                continue

            if _CORRUPTION_RE.search(fact.claim):
                contradicted = [
                    a
                    for a in mentioned_assets
                    if a in impact_by_asset
                    and impact_by_asset[a]["impact_classification"] == "POTENTIALLY_IMPACTED"
                ]
                if contradicted:
                    removed_claims += 1
                    warnings.append(
                        f"Downgraded unsupported corruption claim on {contradicted} "
                        "(Phase 3 records POTENTIALLY_IMPACTED, not CONFIRMED_IMPACTED)."
                    )
                    sanitized.unknowns.append(
                        f"[Downgraded unconfirmed corruption claim]: {fact.claim}"
                    )
                    continue

            kept_facts.append(fact.model_copy(update={"evidence_ids": valid_eids}))
        sanitized.confirmed_facts = kept_facts

        # 5. Verify root_cause_hypotheses citations & warn on unbacked HIGH confidence
        kept_hyps = []
        for hyp in sanitized.root_cause_hypotheses:
            sup = _filter_ev_ids(hyp.supporting_evidence, "root_cause_hypotheses.supporting")
            con = _filter_ev_ids(hyp.contradicting_evidence, "root_cause_hypotheses.contradicting")
            conf = hyp.confidence
            if not sup and conf == ConfidenceLevel.HIGH:
                conf = ConfidenceLevel.LOW
                warnings.append(
                    "Downgraded uncited HIGH confidence hypothesis to LOW confidence."
                )
            kept_hyps.append(
                hyp.model_copy(
                    update={
                        "supporting_evidence": sup,
                        "contradicting_evidence": con,
                        "confidence": conf,
                    }
                )
            )
        sanitized.root_cause_hypotheses = kept_hyps

        # 6. Verify contributing_factors and recommended_checks citations
        sanitized.contributing_factors = [
            cf.model_copy(
                update={"evidence_ids": _filter_ev_ids(cf.evidence_ids, "contributing_factors")}
            )
            for cf in sanitized.contributing_factors
        ]
        sanitized.recommended_checks = [
            rc.model_copy(
                update={"evidence_ids": _filter_ev_ids(rc.evidence_ids, "recommended_checks")}
            )
            for rc in sanitized.recommended_checks
        ]

        # 7. Verify downstream_impact agrees with Phase 3 recorded classification
        verified_impacts = []
        for dimp in sanitized.downstream_impact:
            ev_ids = _filter_ev_ids(dimp.evidence_ids, f"downstream_impact:{dimp.asset_id}")
            cls_val = dimp.impact_classification
            op_val = dimp.operational_status
            rec = impact_by_asset.get(dimp.asset_id)
            if rec is not None and cls_val != rec["impact_classification"]:
                warnings.append(
                    f"Aligned downstream impact for '{dimp.asset_id}' from '{cls_val}' to "
                    f"Phase 3 recorded '{rec['impact_classification']}'."
                )
                cls_val = str(rec["impact_classification"])
                op_val = str(rec.get("operational_status") or op_val)
            verified_impacts.append(
                dimp.model_copy(
                    update={
                        "impact_classification": cls_val,
                        "operational_status": op_val,
                        "evidence_ids": ev_ids,
                    }
                )
            )
        sanitized.downstream_impact = verified_impacts

        # 8. Aggregate canonical verified evidence references
        all_cited: list[str] = []
        for eid in _filter_ev_ids(sanitized.evidence_references, "evidence_references"):
            if eid not in all_cited:
                all_cited.append(eid)
        for fact in sanitized.confirmed_facts:
            for eid in fact.evidence_ids:
                if eid not in all_cited:
                    all_cited.append(eid)
        for hyp in sanitized.root_cause_hypotheses:
            for eid in hyp.supporting_evidence:
                if eid not in all_cited:
                    all_cited.append(eid)
        sanitized.evidence_references = all_cited

        val_status = (
            "PASSED_WITH_WARNINGS"
            if (warnings or invalid_ids or removed_claims > 0)
            else "PASSED"
        )
        return VerificationResult(
            validation_status=val_status,
            warnings=warnings,
            removed_claims_count=removed_claims,
            invalid_evidence_ids=sorted(invalid_ids),
            sanitized_report=sanitized,
        )
