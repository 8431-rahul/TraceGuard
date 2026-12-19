"""Environment-independent project path resolution using pathlib."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


def find_project_root(start: Path | None = None) -> Path:
    """Locate the TraceGuard project root without hardcoding absolute paths.

    Searches upward from ``start`` (or current working directory, then package
    location) for ``pyproject.toml`` or ``config/pipelines.yaml``.
    """
    candidates = [start.resolve()] if start is not None else [
        Path.cwd().resolve(),
        Path(__file__).resolve().parent,
    ]
    for origin in candidates:
        for directory in (origin, *origin.parents):
            if (directory / "pyproject.toml").is_file() or (
                directory / "config" / "pipelines.yaml"
            ).is_file():
                return directory
    return Path.cwd().resolve()


@dataclass(frozen=True)
class StoragePaths:
    """Resolved filesystem paths for TraceGuard data layers, metadata, and logs."""

    project_root: Path
    raw_dir: Path
    staging_dir: Path
    bronze_dir: Path
    silver_dir: Path
    gold_dir: Path
    quarantine_dir: Path
    metadata_db: Path
    logs_dir: Path
    models_dir: Path
    lineage_events_dir: Path
    recovery_dir: Path

    @property
    def recovery_backups_dir(self) -> Path:
        return self.recovery_dir / "backups"

    @property
    def recovery_staging_dir(self) -> Path:
        return self.recovery_dir / "staging"

    @property
    def recovery_artifacts_dir(self) -> Path:
        return self.recovery_dir / "artifacts"

    @property
    def streaming_dir(self) -> Path:
        return self.project_root / "data" / "streaming"

    @property
    def streaming_archive_dir(self) -> Path:
        return self.streaming_dir / "archive"

    @property
    def lakehouse_warehouse_dir(self) -> Path:
        return self.project_root / "data" / "lakehouse" / "warehouse"

    @property
    def lakehouse_benchmarks_dir(self) -> Path:
        return self.project_root / "data" / "lakehouse" / "benchmarks"

    @property
    def spark_benchmarks_dir(self) -> Path:
        return self.project_root / "data" / "spark_benchmarks"

    @classmethod
    def from_root(
        cls,
        project_root: Path | None = None,
        *,
        raw_dir: str | Path = "data/raw",
        staging_dir: str | Path = "data/staging",
        bronze_dir: str | Path = "data/bronze",
        silver_dir: str | Path = "data/silver",
        gold_dir: str | Path = "data/gold",
        quarantine_dir: str | Path = "data/quarantine",
        metadata_db: str | Path = "data/metadata/traceguard.db",
        logs_dir: str | Path = "logs",
        models_dir: str | Path = "models/anomaly_detection",
        lineage_events_dir: str | Path = "data/metadata/lineage_events",
        recovery_dir: str | Path = "data/recovery",
    ) -> StoragePaths:
        """Build resolved StoragePaths relative to ``project_root``."""
        root = (project_root or find_project_root()).resolve()

        def _resolve(rel_or_abs: str | Path) -> Path:
            path = Path(rel_or_abs)
            return path if path.is_absolute() else (root / path)

        return cls(
            project_root=root,
            raw_dir=_resolve(raw_dir),
            staging_dir=_resolve(staging_dir),
            bronze_dir=_resolve(bronze_dir),
            silver_dir=_resolve(silver_dir),
            gold_dir=_resolve(gold_dir),
            quarantine_dir=_resolve(quarantine_dir),
            metadata_db=_resolve(metadata_db),
            logs_dir=_resolve(logs_dir),
            models_dir=_resolve(models_dir),
            lineage_events_dir=_resolve(lineage_events_dir),
            recovery_dir=_resolve(recovery_dir),
        )

    def ensure_directories(self) -> None:
        """Create all required storage, metadata, and log directories if missing."""
        for directory in (
            self.raw_dir,
            self.staging_dir,
            self.bronze_dir,
            self.silver_dir,
            self.gold_dir,
            self.quarantine_dir,
            self.metadata_db.parent,
            self.logs_dir,
            self.models_dir,
            self.lineage_events_dir,
            self.recovery_dir,
            self.recovery_backups_dir,
            self.recovery_staging_dir,
            self.recovery_artifacts_dir,
            self.streaming_archive_dir,
            self.lakehouse_warehouse_dir,
            self.lakehouse_benchmarks_dir,
            self.spark_benchmarks_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)


def validate_safe_subpath(
    candidate: Path,
    allowed_roots: list[Path] | tuple[Path, ...],
    *,
    label: str = "path",
) -> Path:
    """Resolve ``candidate`` and enforce containment inside one of ``allowed_roots``."""
    resolved = candidate.resolve()
    for root in allowed_roots:
        resolved_root = root.resolve()
        if resolved == resolved_root or resolved_root in resolved.parents:
            return resolved
    raise PermissionError(
        f"{label} '{candidate}' resolves outside approved directories: "
        f"{[str(r.resolve()) for r in allowed_roots]}"
    )
