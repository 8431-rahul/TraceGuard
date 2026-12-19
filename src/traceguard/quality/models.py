"""Data quality result models and status enumerations."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, Field


class CheckStatus(StrEnum):
    """Outcome status for an individual data quality check."""

    PASS = "PASS"
    WARNING = "WARNING"
    FAIL = "FAIL"


class QualityCheckResult(BaseModel):
    """Structured result emitted by each data quality validation check."""

    check_name: str
    dataset_name: str
    check_status: CheckStatus
    observed_value: str
    expected_value: str
    failure_message: str | None = None
    executed_at: str


class QualityReport(BaseModel):
    """Aggregated quality report for a dataset evaluation."""

    dataset_name: str
    schema_fingerprint: str
    total_records: int
    null_percentage: float
    duplicate_percentage: float
    invalid_records_count: int
    checks: list[QualityCheckResult] = Field(default_factory=list)

    @property
    def overall_status(self) -> CheckStatus:
        """Compute worst check status across all checks."""
        if any(c.check_status == CheckStatus.FAIL for c in self.checks):
            return CheckStatus.FAIL
        if any(c.check_status == CheckStatus.WARNING for c in self.checks):
            return CheckStatus.WARNING
        return CheckStatus.PASS

    @property
    def failed_checks(self) -> list[QualityCheckResult]:
        """Return checks with FAIL status."""
        return [c for c in self.checks if c.check_status == CheckStatus.FAIL]

    @property
    def warning_checks(self) -> list[QualityCheckResult]:
        """Return checks with WARNING status."""
        return [c for c in self.checks if c.check_status == CheckStatus.WARNING]
