"""Explicit allowlisted registry of safe deterministic recovery actions and path guards."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from traceguard.config.loader import TraceGuardConfig
from traceguard.recovery.models import RecoveryAction
from traceguard.storage.paths import validate_safe_subpath


class RecoveryNotSupportedError(ValueError):
    """Raised when an unknown, unsupported, or unsafe recovery action is requested."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(message)


@dataclass(frozen=True)
class RecoveryHandlerSpec:
    """Metadata describing an allowlisted deterministic recovery action."""

    action: RecoveryAction
    description: str
    risk_level: str
    modifies_business_outputs: bool
    supports_window_replay: bool
    requires_backup: bool
    requires_artifact_version: bool


_HANDLER_REGISTRY: dict[RecoveryAction, RecoveryHandlerSpec] = {
    RecoveryAction.RETRY_PIPELINE: RecoveryHandlerSpec(
        action=RecoveryAction.RETRY_PIPELINE,
        description=(
            "Re-execute the selected pipeline using its registered raw/upstream source in an "
            "isolated staging directory, validate quality, reconcile, and atomically promote."
        ),
        risk_level="MEDIUM",
        modifies_business_outputs=True,
        supports_window_replay=False,
        requires_backup=True,
        requires_artifact_version=False,
    ),
    RecoveryAction.REPLAY_FROM_RAW: RecoveryHandlerSpec(
        action=RecoveryAction.REPLAY_FROM_RAW,
        description=(
            "Reprocess a pipeline from its registered immutable raw source CSV (full or "
            "supported time-window), re-evaluate quality & lineage, and atomically promote."
        ),
        risk_level="MEDIUM",
        modifies_business_outputs=True,
        supports_window_replay=True,
        requires_backup=True,
        requires_artifact_version=False,
    ),
    RecoveryAction.REPROCESS_DOWNSTREAM: RecoveryHandlerSpec(
        action=RecoveryAction.REPROCESS_DOWNSTREAM,
        description=(
            "Re-execute downstream dependent pipelines in topological order after verifying "
            "all required upstream Silver/Bronze outputs are valid."
        ),
        risk_level="MEDIUM",
        modifies_business_outputs=True,
        supports_window_replay=False,
        requires_backup=True,
        requires_artifact_version=False,
    ),
    RecoveryAction.RESTORE_PREVIOUS_VALID_VERSION: RecoveryHandlerSpec(
        action=RecoveryAction.RESTORE_PREVIOUS_VALID_VERSION,
        description=(
            "Restore a previously recorded VALID dataset version whose physical artifact and "
            "SHA-256 fingerprint are verified on disk, re-validate quality, and atomically promote."
        ),
        risk_level="HIGH",
        modifies_business_outputs=True,
        supports_window_replay=False,
        requires_backup=True,
        requires_artifact_version=True,
    ),
    RecoveryAction.REVALIDATE_DATASET: RecoveryHandlerSpec(
        action=RecoveryAction.REVALIDATE_DATASET,
        description=(
            "Run the deterministic DataQualityEngine in read-only mode against the active "
            "dataset without mutating files."
        ),
        risk_level="LOW",
        modifies_business_outputs=False,
        supports_window_replay=False,
        requires_backup=False,
        requires_artifact_version=False,
    ),
    RecoveryAction.RECONCILE_OUTPUT: RecoveryHandlerSpec(
        action=RecoveryAction.RECONCILE_OUTPUT,
        description=(
            "Compare the active dataset against historical valid versions and business "
            "invariants without overwriting outputs."
        ),
        risk_level="LOW",
        modifies_business_outputs=False,
        supports_window_replay=False,
        requires_backup=False,
        requires_artifact_version=False,
    ),
}


def list_registered_actions() -> list[RecoveryHandlerSpec]:
    """Return all allowlisted recovery actions."""
    return list(_HANDLER_REGISTRY.values())


def get_registered_action(action: RecoveryAction | str) -> RecoveryHandlerSpec:
    """Validate and resolve ``action`` strictly against the explicit allowlist."""
    try:
        enum_val = action if isinstance(action, RecoveryAction) else RecoveryAction(str(action))
    except ValueError as exc:
        allowed = ", ".join(a.value for a in RecoveryAction)
        raise RecoveryNotSupportedError(
            "RECOVERY_NOT_SUPPORTED",
            f"Unsupported recovery action '{action}'. Allowed actions: {allowed}",
        ) from exc
    if enum_val not in _HANDLER_REGISTRY:
        raise RecoveryNotSupportedError(
            "RECOVERY_NOT_SUPPORTED",
            f"Recovery action '{enum_val.value}' is not registered.",
        )
    return _HANDLER_REGISTRY[enum_val]


def ensure_approved_storage_path(path: Path, config: TraceGuardConfig) -> Path:
    """Ensure ``path`` stays strictly inside approved project data storage (blocks traversal)."""
    approved_roots = [
        config.storage.raw_dir,
        config.storage.bronze_dir,
        config.storage.silver_dir,
        config.storage.gold_dir,
        config.storage.quarantine_dir,
        config.storage.staging_dir,
        config.storage.recovery_dir,
    ]
    return validate_safe_subpath(path, approved_roots, label="Recovery storage path")
