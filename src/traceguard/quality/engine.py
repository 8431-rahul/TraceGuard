"""Reusable, configuration-driven data quality validation and quarantine engine."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime

import pandas as pd

from traceguard.config.models import DatasetQualityRules, NumericRangeRule
from traceguard.quality.models import CheckStatus, QualityCheckResult, QualityReport


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def compute_schema_fingerprint(df: pd.DataFrame) -> str:
    """Compute a deterministic SHA-256 fingerprint of column names and dtypes."""
    parts = [f"{col}:{df[col].dtype}" for col in sorted(df.columns.astype(str))]
    digest = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()
    return digest[:16]


def _check_value_conformance(series: pd.Series, expected_type: str) -> int:
    """Return the count of non-null values in ``series`` incompatible with ``expected_type``."""
    non_null = series.dropna()
    if non_null.empty:
        return 0

    if expected_type == "string":
        if pd.api.types.is_numeric_dtype(series) or pd.api.types.is_bool_dtype(series):
            return int(len(non_null))
        return 0

    if expected_type == "float64":
        parsed = pd.to_numeric(non_null, errors="coerce")
        return int(parsed.isna().sum())

    if expected_type == "int64":
        parsed = pd.to_numeric(non_null, errors="coerce")
        invalid_num = parsed.isna()
        non_int = (~invalid_num) & ((parsed % 1) != 0)
        return int((invalid_num | non_int).sum())

    if expected_type in {"datetime", "date"}:
        if pd.api.types.is_datetime64_any_dtype(series):
            return 0
        parsed = pd.to_datetime(non_null, errors="coerce", format="mixed", utc=True)
        return int(parsed.isna().sum())

    return 0


class DataQualityEngine:
    """Runs configurable quality checks and quarantines invalid rows."""

    def evaluate(
        self,
        df: pd.DataFrame,
        dataset_name: str,
        rules: DatasetQualityRules,
    ) -> tuple[QualityReport, pd.DataFrame, pd.DataFrame]:
        """Evaluate all quality checks and split valid Silver vs Quarantine DataFrames."""
        executed_at = _now_iso()
        fingerprint = compute_schema_fingerprint(df)
        checks: list[QualityCheckResult] = []

        checks.append(self._check_schema(df, dataset_name, rules, executed_at))
        checks.append(self._check_required_columns(df, dataset_name, rules, executed_at))
        checks.append(self._check_data_types(df, dataset_name, rules, executed_at))
        checks.append(self._check_record_count(df, dataset_name, rules, executed_at))

        null_check, null_pct = self._check_nulls(df, dataset_name, rules, executed_at)
        checks.append(null_check)

        dup_check, dup_pct = self._check_duplicates(df, dataset_name, rules, executed_at)
        checks.append(dup_check)

        checks.append(self._check_unique_identifier(df, dataset_name, rules, executed_at))

        for col, range_rule in rules.numeric_ranges.items():
            checks.append(
                self._check_numeric_range(df, dataset_name, col, range_rule, executed_at)
            )

        silver_df, quarantine_df = self._split_and_standardize(df, rules)
        report = QualityReport(
            dataset_name=dataset_name,
            schema_fingerprint=fingerprint,
            total_records=len(df),
            null_percentage=null_pct,
            duplicate_percentage=dup_pct,
            invalid_records_count=len(quarantine_df),
            checks=checks,
        )
        return report, silver_df, quarantine_df

    def _check_schema(
        self,
        df: pd.DataFrame,
        dataset_name: str,
        rules: DatasetQualityRules,
        executed_at: str,
    ) -> QualityCheckResult:
        expected_cols = list(rules.expected_schema.keys())
        actual_cols = [str(c) for c in df.columns]
        missing = sorted(set(expected_cols) - set(actual_cols))
        extra = sorted(set(actual_cols) - set(expected_cols))

        if missing or (rules.strict_schema and extra):
            parts: list[str] = []
            if missing:
                parts.append(f"missing={missing}")
            if extra and rules.strict_schema:
                parts.append(f"unexpected={extra}")
            return QualityCheckResult(
                check_name="schema_validation",
                dataset_name=dataset_name,
                check_status=CheckStatus.FAIL,
                observed_value=f"columns={actual_cols}",
                expected_value=f"columns={expected_cols} (strict={rules.strict_schema})",
                failure_message=f"Schema mismatch detected: {', '.join(parts)}",
                executed_at=executed_at,
            )

        return QualityCheckResult(
            check_name="schema_validation",
            dataset_name=dataset_name,
            check_status=CheckStatus.PASS,
            observed_value=f"{len(actual_cols)} columns matched",
            expected_value=f"{len(expected_cols)} expected columns",
            executed_at=executed_at,
        )

    def _check_required_columns(
        self,
        df: pd.DataFrame,
        dataset_name: str,
        rules: DatasetQualityRules,
        executed_at: str,
    ) -> QualityCheckResult:
        actual = set(df.columns.astype(str))
        missing = sorted(set(rules.required_columns) - actual)
        if missing:
            return QualityCheckResult(
                check_name="required_columns",
                dataset_name=dataset_name,
                check_status=CheckStatus.FAIL,
                observed_value=f"missing={missing}",
                expected_value=f"required={rules.required_columns}",
                failure_message=f"Missing required columns: {missing}",
                executed_at=executed_at,
            )
        return QualityCheckResult(
            check_name="required_columns",
            dataset_name=dataset_name,
            check_status=CheckStatus.PASS,
            observed_value=f"all {len(rules.required_columns)} present",
            expected_value=f"required={len(rules.required_columns)}",
            executed_at=executed_at,
        )

    def _check_data_types(
        self,
        df: pd.DataFrame,
        dataset_name: str,
        rules: DatasetQualityRules,
        executed_at: str,
    ) -> QualityCheckResult:
        mismatches: dict[str, int] = {}
        for col, expected_type in rules.expected_schema.items():
            if col not in df.columns:
                continue
            bad_count = _check_value_conformance(df[col], expected_type)
            if bad_count > 0:
                mismatches[col] = bad_count

        if mismatches:
            return QualityCheckResult(
                check_name="data_types",
                dataset_name=dataset_name,
                check_status=CheckStatus.FAIL,
                observed_value=f"invalid_by_column={mismatches}",
                expected_value="0 type mismatches",
                failure_message=f"Data type conformance errors: {mismatches}",
                executed_at=executed_at,
            )
        return QualityCheckResult(
            check_name="data_types",
            dataset_name=dataset_name,
            check_status=CheckStatus.PASS,
            observed_value="0 type mismatches",
            expected_value="0 type mismatches",
            executed_at=executed_at,
        )

    def _check_record_count(
        self,
        df: pd.DataFrame,
        dataset_name: str,
        rules: DatasetQualityRules,
        executed_at: str,
    ) -> QualityCheckResult:
        count = len(df)
        fail_min = rules.record_count.fail_min
        warn_min = rules.record_count.warning_min

        if count < fail_min:
            return QualityCheckResult(
                check_name="record_count",
                dataset_name=dataset_name,
                check_status=CheckStatus.FAIL,
                observed_value=str(count),
                expected_value=f">= {fail_min} (warn >= {warn_min})",
                failure_message=f"Record count {count} fell below fail minimum {fail_min}.",
                executed_at=executed_at,
            )
        if count < warn_min:
            return QualityCheckResult(
                check_name="record_count",
                dataset_name=dataset_name,
                check_status=CheckStatus.WARNING,
                observed_value=str(count),
                expected_value=f">= {warn_min}",
                failure_message=f"Record count {count} is below warning threshold {warn_min}.",
                executed_at=executed_at,
            )
        return QualityCheckResult(
            check_name="record_count",
            dataset_name=dataset_name,
            check_status=CheckStatus.PASS,
            observed_value=str(count),
            expected_value=f">= {warn_min}",
            executed_at=executed_at,
        )

    def _check_nulls(
        self,
        df: pd.DataFrame,
        dataset_name: str,
        rules: DatasetQualityRules,
        executed_at: str,
    ) -> tuple[QualityCheckResult, float]:
        cols = [c for c in (rules.non_null_columns or list(df.columns)) if c in df.columns]
        if df.empty or not cols:
            return (
                QualityCheckResult(
                    check_name="null_percentage",
                    dataset_name=dataset_name,
                    check_status=CheckStatus.PASS,
                    observed_value="0.00%",
                    expected_value=f"<= {rules.null_thresholds.fail_pct:.2f}%",
                    executed_at=executed_at,
                ),
                0.0,
            )

        total_cells = len(df) * len(cols)
        null_cells = int(df[cols].isna().sum().sum())
        null_pct = round((null_cells / total_cells) * 100.0, 4)

        col_null_pcts = {
            c: round((int(df[c].isna().sum()) / len(df)) * 100.0, 2)
            for c in cols
            if int(df[c].isna().sum()) > 0
        }
        max_col_pct = max(col_null_pcts.values(), default=0.0)
        effective_pct = max(null_pct, max_col_pct)

        fail_pct = rules.null_thresholds.fail_pct
        warn_pct = rules.null_thresholds.warning_pct

        if effective_pct > fail_pct:
            return (
                QualityCheckResult(
                    check_name="null_percentage",
                    dataset_name=dataset_name,
                    check_status=CheckStatus.FAIL,
                    observed_value=f"{null_pct:.2f}% (max_col={max_col_pct:.2f}%)",
                    expected_value=f"<= {fail_pct:.2f}%",
                    failure_message=f"Null percentage exceeded fail threshold: {col_null_pcts}",
                    executed_at=executed_at,
                ),
                null_pct,
            )
        if effective_pct > warn_pct:
            return (
                QualityCheckResult(
                    check_name="null_percentage",
                    dataset_name=dataset_name,
                    check_status=CheckStatus.WARNING,
                    observed_value=f"{null_pct:.2f}% (max_col={max_col_pct:.2f}%)",
                    expected_value=f"<= {warn_pct:.2f}%",
                    failure_message=f"Null percentage exceeded warning threshold: {col_null_pcts}",
                    executed_at=executed_at,
                ),
                null_pct,
            )
        return (
            QualityCheckResult(
                check_name="null_percentage",
                dataset_name=dataset_name,
                check_status=CheckStatus.PASS,
                observed_value=f"{null_pct:.2f}%",
                expected_value=f"<= {warn_pct:.2f}%",
                executed_at=executed_at,
            ),
            null_pct,
        )

    def _check_duplicates(
        self,
        df: pd.DataFrame,
        dataset_name: str,
        rules: DatasetQualityRules,
        executed_at: str,
    ) -> tuple[QualityCheckResult, float]:
        if df.empty:
            return (
                QualityCheckResult(
                    check_name="duplicate_percentage",
                    dataset_name=dataset_name,
                    check_status=CheckStatus.PASS,
                    observed_value="0.00%",
                    expected_value=f"<= {rules.duplicate_thresholds.fail_pct:.2f}%",
                    executed_at=executed_at,
                ),
                0.0,
            )

        if rules.unique_key and rules.unique_key in df.columns:
            key_dups = int(df[rules.unique_key].dropna().duplicated().sum())
            row_dups = int(df.duplicated().sum())
            dup_count = max(key_dups, row_dups)
        else:
            dup_count = int(df.duplicated().sum())

        dup_pct = round((dup_count / len(df)) * 100.0, 4)
        fail_pct = rules.duplicate_thresholds.fail_pct
        warn_pct = rules.duplicate_thresholds.warning_pct

        if dup_pct > fail_pct:
            return (
                QualityCheckResult(
                    check_name="duplicate_percentage",
                    dataset_name=dataset_name,
                    check_status=CheckStatus.FAIL,
                    observed_value=f"{dup_pct:.2f}% ({dup_count} rows)",
                    expected_value=f"<= {fail_pct:.2f}%",
                    failure_message=(
                        f"Duplicate rate {dup_pct:.2f}% ({dup_count} rows) "
                        f"exceeded fail threshold {fail_pct:.2f}%."
                    ),
                    executed_at=executed_at,
                ),
                dup_pct,
            )
        if dup_pct > warn_pct:
            return (
                QualityCheckResult(
                    check_name="duplicate_percentage",
                    dataset_name=dataset_name,
                    check_status=CheckStatus.WARNING,
                    observed_value=f"{dup_pct:.2f}% ({dup_count} rows)",
                    expected_value=f"<= {warn_pct:.2f}%",
                    failure_message=(
                        f"Duplicate rate {dup_pct:.2f}% ({dup_count} rows) "
                        f"exceeded warning threshold {warn_pct:.2f}%."
                    ),
                    executed_at=executed_at,
                ),
                dup_pct,
            )
        return (
            QualityCheckResult(
                check_name="duplicate_percentage",
                dataset_name=dataset_name,
                check_status=CheckStatus.PASS,
                observed_value=f"{dup_pct:.2f}%",
                expected_value=f"<= {warn_pct:.2f}%",
                executed_at=executed_at,
            ),
            dup_pct,
        )

    def _check_unique_identifier(
        self,
        df: pd.DataFrame,
        dataset_name: str,
        rules: DatasetQualityRules,
        executed_at: str,
    ) -> QualityCheckResult:
        key = rules.unique_key
        if not key:
            return QualityCheckResult(
                check_name="unique_identifier",
                dataset_name=dataset_name,
                check_status=CheckStatus.PASS,
                observed_value="no unique_key configured",
                expected_value="n/a",
                executed_at=executed_at,
            )
        if key not in df.columns:
            return QualityCheckResult(
                check_name="unique_identifier",
                dataset_name=dataset_name,
                check_status=CheckStatus.FAIL,
                observed_value=f"missing {key}",
                expected_value=f"{key} present and unique",
                failure_message=f"Unique identifier column '{key}' is missing.",
                executed_at=executed_at,
            )

        null_keys = int(df[key].isna().sum())
        dup_keys = int(df[key].dropna().duplicated().sum())
        if null_keys > 0 or dup_keys > 0:
            dup_pct = (dup_keys / len(df)) * 100.0 if len(df) > 0 else 0.0
            null_pct = (null_keys / len(df)) * 100.0 if len(df) > 0 else 0.0
            status = (
                CheckStatus.FAIL
                if (
                    dup_pct > rules.duplicate_thresholds.fail_pct
                    or null_pct > rules.null_thresholds.fail_pct
                )
                else CheckStatus.WARNING
            )
            return QualityCheckResult(
                check_name="unique_identifier",
                dataset_name=dataset_name,
                check_status=status,
                observed_value=f"nulls={null_keys}, duplicates={dup_keys}",
                expected_value=f"0 nulls and 0 duplicates in {key}",
                failure_message=(
                    f"Unique identifier '{key}' violations: {null_keys} nulls, "
                    f"{dup_keys} duplicates."
                ),
                executed_at=executed_at,
            )
        return QualityCheckResult(
            check_name="unique_identifier",
            dataset_name=dataset_name,
            check_status=CheckStatus.PASS,
            observed_value=f"{len(df)} unique values in {key}",
            expected_value="0 nulls and 0 duplicates",
            executed_at=executed_at,
        )

    def _check_numeric_range(
        self,
        df: pd.DataFrame,
        dataset_name: str,
        column: str,
        range_rule: NumericRangeRule,
        executed_at: str,
    ) -> QualityCheckResult:
        check_name = f"numeric_range:{column}"
        if column not in df.columns:
            return QualityCheckResult(
                check_name=check_name,
                dataset_name=dataset_name,
                check_status=CheckStatus.FAIL,
                observed_value="missing column",
                expected_value=f"[{range_rule.min}, {range_rule.max}]",
                failure_message=f"Column '{column}' missing for numeric range check.",
                executed_at=executed_at,
            )

        numeric_series = pd.to_numeric(df[column], errors="coerce")
        valid_nums = numeric_series.dropna()
        if valid_nums.empty:
            return QualityCheckResult(
                check_name=check_name,
                dataset_name=dataset_name,
                check_status=CheckStatus.PASS if df.empty else CheckStatus.FAIL,
                observed_value="no numeric values",
                expected_value=f"[{range_rule.min}, {range_rule.max}]",
                failure_message=None if df.empty else f"Column '{column}' has no valid numbers.",
                executed_at=executed_at,
            )

        out_mask = pd.Series(False, index=valid_nums.index)
        if range_rule.min is not None:
            out_mask = out_mask | (valid_nums < range_rule.min)
        if range_rule.max is not None:
            out_mask = out_mask | (valid_nums > range_rule.max)

        out_count = int(out_mask.sum())
        out_pct = round((out_count / len(df)) * 100.0, 4) if len(df) > 0 else 0.0
        expected_desc = f"[{range_rule.min}, {range_rule.max}]"

        if out_pct > range_rule.fail_outlier_pct:
            return QualityCheckResult(
                check_name=check_name,
                dataset_name=dataset_name,
                check_status=CheckStatus.FAIL,
                observed_value=f"{out_count} out of range ({out_pct:.2f}%)",
                expected_value=f"{expected_desc}, <= {range_rule.fail_outlier_pct:.2f}% outliers",
                failure_message=(
                    f"{out_count} rows in '{column}' out of bounds {expected_desc}."
                ),
                executed_at=executed_at,
            )
        if out_pct > range_rule.warning_outlier_pct:
            return QualityCheckResult(
                check_name=check_name,
                dataset_name=dataset_name,
                check_status=CheckStatus.WARNING,
                observed_value=f"{out_count} out of range ({out_pct:.2f}%)",
                expected_value=f"{expected_desc}, <= {range_rule.warning_outlier_pct:.2f}%",
                failure_message=(
                    f"{out_count} rows in '{column}' out of bounds {expected_desc}."
                ),
                executed_at=executed_at,
            )
        return QualityCheckResult(
            check_name=check_name,
            dataset_name=dataset_name,
            check_status=CheckStatus.PASS,
            observed_value=f"min={valid_nums.min():.2f}, max={valid_nums.max():.2f}",
            expected_value=expected_desc,
            executed_at=executed_at,
        )

    def _split_and_standardize(
        self,
        df: pd.DataFrame,
        rules: DatasetQualityRules,
    ) -> tuple[pd.DataFrame, pd.DataFrame]:
        """Standardize types and separate invalid/duplicate rows into quarantine."""
        if df.empty:
            return df.copy(), df.iloc[0:0].copy()

        working = df.copy()
        working.columns = [str(c).strip() for c in working.columns]

        reasons: list[list[str]] = [[] for _ in range(len(working))]
        index_to_pos = {idx: pos for pos, idx in enumerate(working.index)}

        for col in rules.non_null_columns:
            if col in working.columns:
                null_idx = working.index[working[col].isna()]
                for idx in null_idx:
                    reasons[index_to_pos[idx]].append(f"null:{col}")

        for col, expected_type in rules.expected_schema.items():
            if col not in working.columns:
                continue
            if expected_type == "float64":
                coerced = pd.to_numeric(working[col], errors="coerce")
                bad_idx = working.index[working[col].notna() & coerced.isna()]
                for idx in bad_idx:
                    reasons[index_to_pos[idx]].append(f"type:{col}")
                working[col] = coerced
            elif expected_type == "int64":
                coerced = pd.to_numeric(working[col], errors="coerce")
                bad_mask = working[col].notna() & (coerced.isna() | ((coerced % 1) != 0))
                for idx in working.index[bad_mask]:
                    reasons[index_to_pos[idx]].append(f"type:{col}")
                working[col] = coerced.astype("Int64")
            elif expected_type == "datetime":
                coerced = pd.to_datetime(working[col], errors="coerce", format="mixed", utc=True)
                bad_idx = working.index[working[col].notna() & coerced.isna()]
                for idx in bad_idx:
                    reasons[index_to_pos[idx]].append(f"type:{col}")
                working[col] = coerced
            elif expected_type == "date":
                coerced = pd.to_datetime(working[col], errors="coerce", format="mixed")
                bad_idx = working.index[working[col].notna() & coerced.isna()]
                for idx in bad_idx:
                    reasons[index_to_pos[idx]].append(f"type:{col}")
                working[col] = coerced.dt.date
            elif expected_type == "string":
                non_null_mask = working[col].notna()
                working.loc[non_null_mask, col] = (
                    working.loc[non_null_mask, col].astype(str).str.strip()
                )

        for col, range_rule in rules.numeric_ranges.items():
            if col not in working.columns:
                continue
            num_series = pd.to_numeric(working[col], errors="coerce")
            bad_mask = pd.Series(False, index=working.index)
            if range_rule.min is not None:
                bad_mask = bad_mask | (num_series.notna() & (num_series < range_rule.min))
            if range_rule.max is not None:
                bad_mask = bad_mask | (num_series.notna() & (num_series > range_rule.max))
            for idx in working.index[bad_mask]:
                reasons[index_to_pos[idx]].append(f"range:{col}")

        if rules.unique_key and rules.unique_key in working.columns:
            dup_mask = working[rules.unique_key].notna() & working[rules.unique_key].duplicated(
                keep="first"
            )
            for idx in working.index[dup_mask]:
                reasons[index_to_pos[idx]].append(f"duplicate:{rules.unique_key}")

        reason_strings = [";".join(r) for r in reasons]
        invalid_mask = pd.Series([bool(r) for r in reason_strings], index=working.index)

        quarantine_df = working.loc[invalid_mask].copy()
        if not quarantine_df.empty:
            quarantine_df["_quarantine_reason"] = [
                reason
                for reason, is_bad in zip(reason_strings, invalid_mask, strict=True)
                if is_bad
            ]

        silver_df = working.loc[~invalid_mask].copy()
        expected_cols = [c for c in rules.expected_schema if c in silver_df.columns]
        if expected_cols:
            silver_df = silver_df[expected_cols]
        return silver_df.reset_index(drop=True), quarantine_df.reset_index(drop=True)
