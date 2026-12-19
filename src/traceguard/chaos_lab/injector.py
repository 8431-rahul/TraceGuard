"""Chaos Lab fault injection module creating non-destructive staged datasets."""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

import pandas as pd


class FaultScenario(StrEnum):
    """Supported Chaos Lab deterministic fault scenarios."""

    SCHEMA_DRIFT = "schema_drift"
    NULL_SPIKE = "null_spike"
    DUPLICATE_BURST = "duplicate_burst"
    VOLUME_DROP = "volume_drop"


@dataclass(frozen=True)
class FaultInjectionResult:
    """Details and evidence produced by a fault injection operation."""

    scenario: FaultScenario
    target_dataset: str
    source_file: Path
    staged_file: Path
    evidence_file: Path
    details: dict[str, Any]


def inject_fault(
    scenario: FaultScenario | str,
    *,
    raw_dir: Path,
    staging_dir: Path,
    target_file_name: str = "orders.csv",
    seed: int = 42,
) -> FaultInjectionResult:
    """Create a fault-injected staged copy of a raw dataset without modifying raw data."""
    try:
        fault = FaultScenario(scenario)
    except ValueError as exc:
        valid = ", ".join(s.value for s in FaultScenario)
        raise ValueError(f"Unsupported fault scenario '{scenario}'. Choose from: {valid}") from exc

    source_path = raw_dir / target_file_name
    if not source_path.is_file():
        raise FileNotFoundError(
            f"Raw dataset not found for fault injection: {source_path}. "
            "Run 'traceguard init-demo-data' first."
        )

    staging_dir.mkdir(parents=True, exist_ok=True)
    df = pd.read_csv(source_path)
    rng = random.Random(seed)
    original_rows = len(df)
    details: dict[str, Any] = {
        "scenario": fault.value,
        "source_file": str(source_path),
        "original_row_count": original_rows,
        "injected_at": datetime.now(UTC).isoformat(),
    }

    if fault == FaultScenario.SCHEMA_DRIFT:
        mutated = df.copy()
        mutated["unexpected_promo_tag"] = "CHAOS_DRIFT"
        sample_count = min(25, len(mutated))
        mutated["transaction_amount"] = mutated["transaction_amount"].astype(object)
        for idx in range(sample_count):
            mutated.at[idx, "transaction_amount"] = "CORRUPTED_AMOUNT"
        details["added_column"] = "unexpected_promo_tag"
        details["corrupted_type_column"] = "transaction_amount"
        details["corrupted_type_rows"] = sample_count

    elif fault == FaultScenario.NULL_SPIKE:
        mutated = df.copy()
        spike_count = max(1, int(len(mutated) * 0.18))
        chosen = rng.sample(range(len(mutated)), k=min(spike_count, len(mutated)))
        mutated.loc[chosen, "transaction_amount"] = None
        mutated.loc[chosen[: max(1, len(chosen) // 2)], "customer_id"] = None
        details["null_injected_rows"] = len(chosen)
        details["null_injected_pct"] = round((len(chosen) / max(len(mutated), 1)) * 100.0, 2)
        details["affected_columns"] = ["transaction_amount", "customer_id"]

    elif fault == FaultScenario.DUPLICATE_BURST:
        dup_count = max(1, int(len(df) * 0.15))
        sample_indices = rng.sample(range(len(df)), k=min(dup_count, len(df)))
        dup_slice = df.iloc[sample_indices].copy()
        mutated = pd.concat([df, dup_slice], ignore_index=True)
        details["duplicated_rows_added"] = len(dup_slice)
        details["new_row_count"] = len(mutated)
        details["duplicate_burst_pct"] = round((len(dup_slice) / max(len(mutated), 1)) * 100.0, 2)

    elif fault == FaultScenario.VOLUME_DROP:
        kept_rows = max(1, int(len(df) * 0.08))
        mutated = df.iloc[:kept_rows].copy()
        details["retained_row_count"] = len(mutated)
        details["dropped_row_count"] = original_rows - len(mutated)
        drop_ratio = (original_rows - len(mutated)) / max(original_rows, 1)
        details["drop_pct"] = round(drop_ratio * 100.0, 2)

    stem = Path(target_file_name).stem
    staged_path = staging_dir / f"{stem}_fault_{fault.value}.csv"
    mutated.to_csv(staged_path, index=False)

    evidence_path = staging_dir / f"fault_evidence_{fault.value}.json"
    details["staged_file"] = str(staged_path)
    details["resulting_row_count"] = len(mutated)
    evidence_path.write_text(json.dumps(details, indent=2), encoding="utf-8")

    return FaultInjectionResult(
        scenario=fault,
        target_dataset=stem,
        source_file=source_path,
        staged_file=staged_path,
        evidence_file=evidence_path,
        details=details,
    )
