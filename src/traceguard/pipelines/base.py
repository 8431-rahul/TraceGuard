"""Base pipeline abstractions and execution context."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import pandas as pd

from traceguard.config.loader import TraceGuardConfig
from traceguard.metadata.repository import PipelineRunRecord
from traceguard.monitoring.tracker import PipelineMonitor
from traceguard.quality.engine import DataQualityEngine


def sanitize_for_bronze_parquet(df: pd.DataFrame) -> pd.DataFrame:
    """Ensure mixed-type object columns serialize cleanly to Bronze Parquet."""
    cleaned = df.copy()
    for col in cleaned.columns:
        if cleaned[col].dtype == object:
            non_null = cleaned[col].dropna()
            if not non_null.empty:
                types = {type(v) for v in non_null}
                if len(types) > 1:
                    cleaned[col] = cleaned[col].where(cleaned[col].isna(), cleaned[col].astype(str))
    return cleaned


@dataclass(frozen=True)
class PipelineContext:
    """Shared runtime context passed to each pipeline execution."""

    config: TraceGuardConfig
    monitor: PipelineMonitor
    quality_engine: DataQualityEngine
    source_overrides: dict[str, Path] = field(default_factory=dict)
    injected_faults: dict[str, str] = field(default_factory=dict)
    fault_evidence: dict[str, dict[str, object]] = field(default_factory=dict)
    lineage_service: Any | None = None


class Pipeline(Protocol):
    """Contract implemented by all TraceGuard data pipelines."""

    name: str

    def run(self, context: PipelineContext) -> PipelineRunRecord:
        """Execute the pipeline and return its persisted run record."""
        ...
