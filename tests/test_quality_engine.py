"""Unit tests for the configurable DataQualityEngine."""

from __future__ import annotations

import pandas as pd

from traceguard.config.models import (
    DatasetQualityRules,
    NumericRangeRule,
    RecordCountRule,
    ThresholdConfig,
)
from traceguard.quality.engine import DataQualityEngine
from traceguard.quality.models import CheckStatus


def _orders_rules(min_records: int = 4) -> DatasetQualityRules:
    return DatasetQualityRules(
        strict_schema=True,
        expected_schema={
            "order_id": "string",
            "customer_id": "string",
            "transaction_amount": "float64",
            "order_timestamp": "datetime",
        },
        required_columns=[
            "order_id",
            "customer_id",
            "transaction_amount",
            "order_timestamp",
        ],
        unique_key="order_id",
        non_null_columns=["order_id", "customer_id", "transaction_amount"],
        null_thresholds=ThresholdConfig(warning_pct=1.0, fail_pct=5.0),
        duplicate_thresholds=ThresholdConfig(warning_pct=0.5, fail_pct=2.0),
        record_count=RecordCountRule(warning_min=min_records, fail_min=min_records),
        numeric_ranges={
            "transaction_amount": NumericRangeRule(
                min=0.01,
                max=10000.0,
                warning_outlier_pct=0.5,
                fail_outlier_pct=2.0,
            )
        },
    )


def _clean_orders_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "order_id": ["ORD-1", "ORD-2", "ORD-3", "ORD-4"],
            "customer_id": ["CUST-1", "CUST-2", "CUST-3", "CUST-4"],
            "transaction_amount": [25.50, 120.00, 49.99, 310.10],
            "order_timestamp": [
                "2026-12-01T10:00:00+00:00",
                "2026-12-02T11:00:00+00:00",
                "2026-12-03T12:00:00+00:00",
                "2026-12-04T13:00:00+00:00",
            ],
        }
    )


def test_clean_dataset_passes_all_checks() -> None:
    engine = DataQualityEngine()
    report, silver_df, quarantine_df = engine.evaluate(
        _clean_orders_df(), "orders", _orders_rules()
    )

    assert report.overall_status == CheckStatus.PASS
    assert len(silver_df) == 4
    assert quarantine_df.empty
    assert report.null_percentage == 0.0
    assert report.duplicate_percentage == 0.0


def test_schema_validation_detects_unexpected_and_missing_columns() -> None:
    engine = DataQualityEngine()
    df = _clean_orders_df()
    df["unexpected_col"] = "extra"

    report, _, _ = engine.evaluate(df, "orders", _orders_rules())
    schema_check = next(c for c in report.checks if c.check_name == "schema_validation")
    assert schema_check.check_status == CheckStatus.FAIL
    assert report.overall_status == CheckStatus.FAIL


def test_null_detection_and_quarantine() -> None:
    engine = DataQualityEngine()
    df = _clean_orders_df()
    df.loc[0, "transaction_amount"] = None

    report, silver_df, quarantine_df = engine.evaluate(df, "orders", _orders_rules())
    null_check = next(c for c in report.checks if c.check_name == "null_percentage")
    assert null_check.check_status == CheckStatus.FAIL
    assert len(quarantine_df) == 1
    assert len(silver_df) == 3


def test_duplicate_detection_and_quarantine() -> None:
    engine = DataQualityEngine()
    df = _clean_orders_df()
    df = pd.concat([df, df.iloc[[0]]], ignore_index=True)

    report, silver_df, quarantine_df = engine.evaluate(df, "orders", _orders_rules())
    dup_check = next(c for c in report.checks if c.check_name == "duplicate_percentage")
    uniq_check = next(c for c in report.checks if c.check_name == "unique_identifier")

    assert dup_check.check_status == CheckStatus.FAIL
    assert uniq_check.check_status == CheckStatus.FAIL
    assert len(quarantine_df) == 1
    assert len(silver_df) == 4


def test_numeric_range_and_type_validation() -> None:
    engine = DataQualityEngine()
    df = _clean_orders_df()
    df.loc[1, "transaction_amount"] = -15.0

    report, silver_df, quarantine_df = engine.evaluate(df, "orders", _orders_rules())
    range_check = next(
        c for c in report.checks if c.check_name == "numeric_range:transaction_amount"
    )
    assert range_check.check_status == CheckStatus.FAIL
    assert len(quarantine_df) == 1
    assert len(silver_df) == 3

    df_bad_type = _clean_orders_df()
    df_bad_type["transaction_amount"] = df_bad_type["transaction_amount"].astype(object)
    df_bad_type.loc[0, "transaction_amount"] = "NOT_A_NUMBER"
    report_type, _, _ = engine.evaluate(df_bad_type, "orders", _orders_rules())
    type_check = next(c for c in report_type.checks if c.check_name == "data_types")
    assert type_check.check_status == CheckStatus.FAIL
