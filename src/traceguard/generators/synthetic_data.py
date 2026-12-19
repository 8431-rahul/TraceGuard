"""Deterministic synthetic e-commerce dataset generator."""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
from faker import Faker

CUSTOMER_SEGMENTS = ["Consumer", "SMB", "Enterprise", "VIP"]
CUSTOMER_SEGMENT_WEIGHTS = [0.55, 0.25, 0.12, 0.08]

ORDER_STATUSES = ["COMPLETED", "SHIPPED", "PROCESSING", "REFUNDED"]
ORDER_STATUS_WEIGHTS = [0.72, 0.16, 0.08, 0.04]

PAYMENT_METHODS = ["CREDIT_CARD", "DEBIT_CARD", "DIGITAL_WALLET", "BANK_TRANSFER"]
PAYMENT_METHOD_WEIGHTS = [0.48, 0.24, 0.20, 0.08]

MERCHANT_IDS = [f"MERCH-{idx:02d}" for idx in range(1, 26)]

DEFAULT_REFERENCE_TIME = datetime(2026, 12, 11, 23, 59, 59, tzinfo=UTC)


@dataclass(frozen=True)
class GenerationSummary:
    """Metadata returned after synthetic CSV generation."""

    seed: int
    days: int
    customers_count: int
    orders_count: int
    customers_path: Path
    orders_path: Path


def generate_customers_dataframe(
    *,
    num_customers: int = 5000,
    seed: int = 42,
    days: int = 30,
    reference_time: datetime = DEFAULT_REFERENCE_TIME,
) -> pd.DataFrame:
    """Generate a deterministic synthetic customers DataFrame."""
    rng = random.Random(seed)
    faker = Faker("en_US")
    faker.seed_instance(seed)

    reg_end = reference_time - timedelta(days=days)
    reg_start = reg_end - timedelta(days=365)
    reg_span_seconds = max(int((reg_end - reg_start).total_seconds()), 1)

    rows: list[dict[str, str]] = []
    for idx in range(1, num_customers + 1):
        customer_id = f"CUST-{idx:05d}"
        name = faker.name()
        slug = "".join(ch.lower() if ch.isalnum() else "." for ch in name).strip(".")
        email = f"{slug}.{idx}@synthetic.traceguard.local"
        city = faker.city()
        offset_sec = rng.randint(0, reg_span_seconds)
        reg_dt = reg_start + timedelta(seconds=offset_sec)
        segment = rng.choices(CUSTOMER_SEGMENTS, weights=CUSTOMER_SEGMENT_WEIGHTS, k=1)[0]
        rows.append(
            {
                "customer_id": customer_id,
                "customer_name": name,
                "email": email,
                "city": city,
                "registration_date": reg_dt.isoformat(),
                "customer_segment": segment,
            }
        )
    return pd.DataFrame(rows)


def generate_orders_dataframe(
    customer_ids: list[str],
    *,
    num_orders: int = 30000,
    seed: int = 42,
    days: int = 30,
    reference_time: datetime = DEFAULT_REFERENCE_TIME,
) -> pd.DataFrame:
    """Generate a deterministic synthetic orders DataFrame with valid customer FKs."""
    if not customer_ids:
        raise ValueError("customer_ids must not be empty when generating orders.")

    rng = random.Random(seed + 1000)
    window_start = (reference_time - timedelta(days=days - 1)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    window_seconds = max(int((reference_time - window_start).total_seconds()), 1)

    rows: list[dict[str, object]] = []
    for idx in range(1, num_orders + 1):
        order_id = f"ORD-{idx:06d}"
        customer_id = rng.choice(customer_ids)
        raw_amount = rng.lognormvariate(4.15, 0.72)
        amount = round(min(max(raw_amount, 5.0), 4999.99), 2)
        status = rng.choices(ORDER_STATUSES, weights=ORDER_STATUS_WEIGHTS, k=1)[0]
        payment = rng.choices(PAYMENT_METHODS, weights=PAYMENT_METHOD_WEIGHTS, k=1)[0]
        offset_sec = rng.randint(0, window_seconds)
        order_ts = window_start + timedelta(seconds=offset_sec)
        merchant_id = rng.choice(MERCHANT_IDS)
        rows.append(
            {
                "order_id": order_id,
                "customer_id": customer_id,
                "transaction_amount": amount,
                "order_status": status,
                "payment_method": payment,
                "order_timestamp": order_ts.isoformat(),
                "merchant_id": merchant_id,
            }
        )
    return pd.DataFrame(rows)


def generate_demo_data(
    raw_dir: Path,
    *,
    seed: int = 42,
    days: int = 30,
    num_customers: int = 5000,
    num_orders: int = 30000,
    reference_time: datetime = DEFAULT_REFERENCE_TIME,
) -> GenerationSummary:
    """Generate synthetic customers.csv and orders.csv inside ``raw_dir``."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    customers_df = generate_customers_dataframe(
        num_customers=num_customers,
        seed=seed,
        days=days,
        reference_time=reference_time,
    )
    orders_df = generate_orders_dataframe(
        customers_df["customer_id"].tolist(),
        num_orders=num_orders,
        seed=seed,
        days=days,
        reference_time=reference_time,
    )

    customers_path = raw_dir / "customers.csv"
    orders_path = raw_dir / "orders.csv"
    customers_df.to_csv(customers_path, index=False)
    orders_df.to_csv(orders_path, index=False)

    return GenerationSummary(
        seed=seed,
        days=days,
        customers_count=len(customers_df),
        orders_count=len(orders_df),
        customers_path=customers_path,
        orders_path=orders_path,
    )
