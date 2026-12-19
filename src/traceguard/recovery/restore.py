"""Backup vaulting, version artifact archival, staging, atomic promotion, & restore."""

from __future__ import annotations

import os
import shutil
import uuid
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from traceguard.config.loader import TraceGuardConfig
from traceguard.lineage.models import VersionStatus
from traceguard.lineage.registry import (
    compute_file_fingerprint,
    inspect_dataset_file,
    normalize_canonical_path,
)
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.pipelines.runner import build_pipeline_registry
from traceguard.quality.engine import DataQualityEngine
from traceguard.quality.models import CheckStatus
from traceguard.recovery.audit import RecoveryMetadataRepository
from traceguard.recovery.preconditions import resolve_restore_artifact
from traceguard.recovery.registry import ensure_approved_storage_path
from traceguard.storage.parquet_io import read_parquet


@dataclass(frozen=True)
class BackupEntry:
    """Single backed-up dataset artifact before promotion."""

    dataset_id: str
    target_path: Path
    backup_path: Path | None
    pre_existing: bool
    pre_content_fingerprint: str | None


@dataclass(frozen=True)
class RestorePreparation:
    """Staged and validated previous dataset version ready for atomic promotion."""

    dataset_id: str
    target_version_id: str
    source_artifact_path: Path
    staged_file: Path
    target_path: Path
    expected_fingerprint: str | None
    record_count: int
    schema_fingerprint: str | None


class BackupAndPromotionManager:
    """Handles safe backups, versioned artifact snapshots, atomic swaps, & rollback."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.config.storage.ensure_directories()
        self.lineage_repo = LineageMetadataRepository(config.storage.metadata_db)
        self.recovery_repo = RecoveryMetadataRepository(config.storage.metadata_db)

    def create_backups(
        self,
        *,
        execution_id: str,
        target_paths: dict[str, Path],
    ) -> list[BackupEntry]:
        """Copy all active target files into an isolated backup folder before mutation."""
        backup_dir = ensure_approved_storage_path(
            self.config.storage.recovery_backups_dir / execution_id,
            self.config,
        )
        backup_dir.mkdir(parents=True, exist_ok=True)
        entries: list[BackupEntry] = []

        for ds_id, target_path in target_paths.items():
            approved_target = ensure_approved_storage_path(target_path, self.config)
            if approved_target.is_file():
                safe_name = f"{ds_id.replace('.', '_')}_{approved_target.name}"
                bkp_path = ensure_approved_storage_path(backup_dir / safe_name, self.config)
                shutil.copy2(approved_target, bkp_path)
                insp = inspect_dataset_file(bkp_path)
                latest_valid = self.lineage_repo.get_latest_valid_version(ds_id)
                self.recovery_repo.record_artifact(
                    execution_id=execution_id,
                    dataset_id=ds_id,
                    dataset_version_id=(
                        str(latest_valid["dataset_version_id"])
                        if latest_valid
                        and latest_valid.get("content_fingerprint") == insp.content_fingerprint
                        else None
                    ),
                    artifact_role="PRE_RECOVERY_BACKUP",
                    file_path=normalize_canonical_path(bkp_path, self.config.project_root),
                    content_fingerprint=insp.content_fingerprint,
                    schema_fingerprint=insp.schema_fingerprint,
                    record_count=insp.row_count,
                    verified=True,
                )
                entries.append(
                    BackupEntry(
                        dataset_id=ds_id,
                        target_path=approved_target,
                        backup_path=bkp_path,
                        pre_existing=True,
                        pre_content_fingerprint=insp.content_fingerprint,
                    )
                )
            else:
                entries.append(
                    BackupEntry(
                        dataset_id=ds_id,
                        target_path=approved_target,
                        backup_path=None,
                        pre_existing=False,
                        pre_content_fingerprint=None,
                    )
                )
        return entries

    def archive_valid_version_snapshot(
        self,
        *,
        execution_id: str | None,
        dataset_id: str,
        version_id: str,
        file_path: Path,
    ) -> Path:
        """Persist an immutable snapshot of a VALID version so future restores succeed."""
        approved_src = ensure_approved_storage_path(file_path, self.config)
        art_dir = ensure_approved_storage_path(
            self.config.storage.recovery_artifacts_dir / dataset_id.replace(".", "_"),
            self.config,
        )
        art_dir.mkdir(parents=True, exist_ok=True)
        dest = ensure_approved_storage_path(
            art_dir / f"{version_id}{approved_src.suffix}",
            self.config,
        )
        if not dest.is_file():
            shutil.copy2(approved_src, dest)
        insp = inspect_dataset_file(dest)
        self.recovery_repo.record_artifact(
            execution_id=execution_id,
            dataset_id=dataset_id,
            dataset_version_id=version_id,
            artifact_role="VALID_VERSION_SNAPSHOT",
            file_path=normalize_canonical_path(dest, self.config.project_root),
            content_fingerprint=insp.content_fingerprint,
            schema_fingerprint=insp.schema_fingerprint,
            record_count=insp.row_count,
            verified=True,
        )
        return dest

    def promote_staged_files(
        self,
        *,
        staged_targets: list[tuple[str, Path, Path]],
        backups: list[BackupEntry],
    ) -> dict[str, str]:
        """Atomically promote staged files via os.replace, restoring backups if any step fails."""
        bkp_by_ds = {b.dataset_id: b for b in backups}
        promoted: list[str] = []
        content_fps: dict[str, str] = {}
        try:
            for ds_id, staged_file, target_path in staged_targets:
                approved_staged = ensure_approved_storage_path(staged_file, self.config)
                approved_target = ensure_approved_storage_path(target_path, self.config)
                if not approved_staged.is_file():
                    raise FileNotFoundError(
                        f"Staged file missing before promotion: {approved_staged}"
                    )
                approved_target.parent.mkdir(parents=True, exist_ok=True)
                # Copy into a temp sibling on same directory so os.replace is strictly atomic
                tmp_sibling = approved_target.with_name(
                    f".tmp_{uuid.uuid4().hex[:8]}_{approved_target.name}"
                )
                shutil.copy2(approved_staged, tmp_sibling)
                os.replace(tmp_sibling, approved_target)
                promoted.append(ds_id)
                fp = compute_file_fingerprint(approved_target)
                if fp:
                    content_fps[ds_id] = fp
            return content_fps
        except Exception:
            # Roll back any partially promoted datasets from verified backups
            for ds_id in reversed(promoted):
                b = bkp_by_ds.get(ds_id)
                if b is None:
                    continue
                if b.pre_existing and b.backup_path and b.backup_path.is_file():
                    tmp_rb = b.target_path.with_name(
                        f".rb_{uuid.uuid4().hex[:8]}_{b.target_path.name}"
                    )
                    shutil.copy2(b.backup_path, tmp_rb)
                    os.replace(tmp_rb, b.target_path)
                elif not b.pre_existing and b.target_path.is_file():
                    b.target_path.unlink(missing_ok=True)
            raise

    def rollback_from_backups(self, backups: list[BackupEntry]) -> list[str]:
        """Explicit rollback restoring verified backup files back to their active locations."""
        restored_ids: list[str] = []
        for b in backups:
            if b.pre_existing and b.backup_path and b.backup_path.is_file():
                tmp_rb = b.target_path.with_name(f".rb_{uuid.uuid4().hex[:8]}_{b.target_path.name}")
                shutil.copy2(b.backup_path, tmp_rb)
                os.replace(tmp_rb, b.target_path)
                restored_ids.append(b.dataset_id)
        return restored_ids


class VersionRestoreService:
    """Stages, validates, & promotes a previous VALID dataset version from verified artifacts."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config
        self.lineage_repo = LineageMetadataRepository(config.storage.metadata_db)
        self.recovery_repo = RecoveryMetadataRepository(config.storage.metadata_db)
        self.quality_engine = DataQualityEngine()

    def target_path_for_dataset(self, dataset_id: str) -> Path:
        ds_rec = self.lineage_repo.get_dataset(dataset_id)
        if ds_rec and ds_rec.get("canonical_path"):
            p = Path(str(ds_rec["canonical_path"]))
            return ensure_approved_storage_path(
                p if p.is_absolute() else (self.config.project_root / p),
                self.config,
            )
        ds_cfg = self.config.lineage_config.datasets.get(dataset_id)
        if ds_cfg:
            return ensure_approved_storage_path(
                self.config.project_root / ds_cfg.path,
                self.config,
            )
        raise ValueError(f"Cannot resolve storage path for dataset '{dataset_id}'.")

    def stage_and_validate_restore(
        self,
        *,
        execution_id: str,
        dataset_id: str,
        version_id: str,
    ) -> RestorePreparation:
        """Verify physical artifact integrity, stage copy, & re-run quality validation."""
        art_path, ver_row, msg = resolve_restore_artifact(
            dataset_id=dataset_id,
            version_id=version_id,
            config=self.config,
            lineage_repo=self.lineage_repo,
            recovery_repo=self.recovery_repo,
        )
        if art_path is None or ver_row is None:
            raise FileNotFoundError(msg)

        target_path = self.target_path_for_dataset(dataset_id)
        stage_dir = ensure_approved_storage_path(
            self.config.storage.recovery_staging_dir / execution_id,
            self.config,
        )
        stage_dir.mkdir(parents=True, exist_ok=True)
        staged_file = ensure_approved_storage_path(
            stage_dir / f"restore_{dataset_id.replace('.', '_')}{art_path.suffix}",
            self.config,
        )
        shutil.copy2(art_path, staged_file)

        # Re-verify staged copy fingerprint matches recorded version
        staged_insp = inspect_dataset_file(staged_file)
        if (
            ver_row.get("content_fingerprint")
            and staged_insp.content_fingerprint != ver_row["content_fingerprint"]
        ):
            raise ValueError(
                f"Staged artifact fingerprint mismatch for {version_id}: "
                f"{staged_insp.content_fingerprint} != {ver_row['content_fingerprint']}"
            )

        # Revalidate schema and data quality on staged Parquet/CSV before promotion
        short_name = dataset_id.split(".", 1)[-1]
        if staged_file.suffix.lower() == ".parquet":
            df = read_parquet(staged_file)
        else:
            df = pd.read_csv(staged_file)

        if (
            dataset_id.startswith(("silver.", "gold."))
            and short_name in self.config.quality_config.datasets
        ):
            rules = self.config.quality_config.datasets[short_name]
            q_report, _, _ = self.quality_engine.evaluate(df, short_name, rules)
            if q_report.overall_status == CheckStatus.FAIL:
                failed_checks = [
                    c.check_name for c in q_report.checks if c.check_status == CheckStatus.FAIL
                ]
                raise ValueError(
                    f"Restored artifact for '{dataset_id}' failed quality checks: {failed_checks}"
                )

        # Verify registered pipeline still parses smoothly if needed
        _ = build_pipeline_registry()
        return RestorePreparation(
            dataset_id=dataset_id,
            target_version_id=version_id,
            source_artifact_path=art_path,
            staged_file=staged_file,
            target_path=target_path,
            expected_fingerprint=ver_row.get("content_fingerprint"),
            record_count=len(df),
            schema_fingerprint=staged_insp.schema_fingerprint,
        )

    def summarize_available_versions(self, dataset_id: str) -> list[dict]:
        """List versions of ``dataset_id`` along with physical artifact verifiability."""
        versions = self.lineage_repo.list_dataset_versions(dataset_id, limit=50)
        out: list[dict] = []
        for v in versions:
            vid = str(v["dataset_version_id"])
            if v["version_status"] == VersionStatus.VALID.value:
                art, _, msg = resolve_restore_artifact(
                    dataset_id=dataset_id,
                    version_id=vid,
                    config=self.config,
                    lineage_repo=self.lineage_repo,
                    recovery_repo=self.recovery_repo,
                )
                verifiable = art is not None
                artifact_note = str(art.name) if art else msg
            else:
                verifiable = False
                artifact_note = f"Status is {v['version_status']}"
            out.append(
                {
                    **v,
                    "restorable": verifiable,
                    "artifact_note": artifact_note,
                }
            )
        return out
