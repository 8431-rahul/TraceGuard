"""Tests for deterministic synthetic e-commerce data generation."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from traceguard.generators.synthetic_data import generate_demo_data


def test_synthetic_data_determinism_and_fk_integrity(tmp_path: Path) -> None:
    raw_a = tmp_path / "run_a"
    raw_b = tmp_path / "run_b"

    summary_a = generate_demo_data(
        raw_a,
        seed=42,
        days=15,
        num_customers=100,
        num_orders=500,
    )
    summary_b = generate_demo_data(
        raw_b,
        seed=42,
        days=15,
        num_customers=100,
        num_orders=500,
    )

    assert summary_a.customers_count == 100
    assert summary_a.orders_count == 500
    cust_a = summary_a.customers_path.read_text(encoding="utf-8")
    cust_b = summary_b.customers_path.read_text(encoding="utf-8")
    assert cust_a == cust_b
    assert summary_a.orders_path.read_text(encoding="utf-8") == summary_b.orders_path.read_text(
        encoding="utf-8"
    )

    customers_df = pd.read_csv(summary_a.customers_path)
    orders_df = pd.read_csv(summary_a.orders_path)

    assert list(customers_df.columns) == [
        "customer_id",
        "customer_name",
        "email",
        "city",
        "registration_date",
        "customer_segment",
    ]
    assert list(orders_df.columns) == [
        "order_id",
        "customer_id",
        "transaction_amount",
        "order_status",
        "payment_method",
        "order_timestamp",
        "merchant_id",
    ]
    assert set(orders_df["customer_id"]).issubset(set(customers_df["customer_id"]))
    assert (orders_df["transaction_amount"] > 0).all()
