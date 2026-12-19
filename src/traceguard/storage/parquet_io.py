"""Parquet storage I/O and DuckDB analytical query helpers."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb
import pandas as pd


def write_parquet(df: pd.DataFrame, path: Path) -> Path:
    """Write a DataFrame to Parquet using PyArrow without altering caller state."""
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, engine="pyarrow", index=False)
    return path


def read_parquet(path: Path) -> pd.DataFrame:
    """Read a Parquet file into a DataFrame using PyArrow."""
    if not path.is_file():
        raise FileNotFoundError(f"Parquet file not found: {path}")
    return pd.read_parquet(path, engine="pyarrow")


def query_parquet_duckdb(
    sql: str,
    params: list[Any] | tuple[Any, ...] | None = None,
) -> pd.DataFrame:
    """Execute a parameterized analytical query with a short-lived DuckDB connection."""
    conn = duckdb.connect(":memory:")
    try:
        cursor = conn.execute(sql, list(params) if params is not None else [])
        return cursor.df()
    finally:
        conn.close()


def compute_daily_revenue_mart_duckdb(
    customers_silver_path: Path,
    orders_silver_path: Path,
) -> pd.DataFrame:
    """Join Silver customers and orders in DuckDB to produce the Gold daily revenue mart."""
    if not customers_silver_path.is_file():
        raise FileNotFoundError(f"Silver customers Parquet not found: {customers_silver_path}")
    if not orders_silver_path.is_file():
        raise FileNotFoundError(f"Silver orders Parquet not found: {orders_silver_path}")

    sql = """
        SELECT
            CAST((o.order_timestamp AT TIME ZONE 'UTC') AS DATE) AS order_date,
            CAST(COUNT(*) AS BIGINT) AS transaction_count,
            CAST(ROUND(SUM(o.transaction_amount), 2) AS DOUBLE) AS daily_revenue,
            CAST(ROUND(AVG(o.transaction_amount), 2) AS DOUBLE) AS average_order_value,
            CAST(COUNT(DISTINCT c.customer_id) AS BIGINT) AS total_customers
        FROM read_parquet(?) AS o
        INNER JOIN read_parquet(?) AS c
            ON o.customer_id = c.customer_id
        GROUP BY CAST((o.order_timestamp AT TIME ZONE 'UTC') AS DATE)
        ORDER BY order_date ASC
    """
    return query_parquet_duckdb(
        sql,
        params=[str(orders_silver_path), str(customers_silver_path)],
    )


def summarize_gold_metrics_duckdb(gold_path: Path) -> dict[str, Any]:
    """Compute summary KPIs from the Gold daily_revenue Parquet file via DuckDB."""
    if not gold_path.is_file():
        return {
            "days_covered": 0,
            "total_revenue": 0.0,
            "total_transactions": 0,
            "avg_daily_revenue": 0.0,
        }

    sql = """
        SELECT
            COUNT(*) AS days_covered,
            COALESCE(ROUND(SUM(daily_revenue), 2), 0.0) AS total_revenue,
            COALESCE(SUM(transaction_count), 0) AS total_transactions,
            COALESCE(ROUND(AVG(daily_revenue), 2), 0.0) AS avg_daily_revenue
        FROM read_parquet(?)
    """
    df = query_parquet_duckdb(sql, params=[str(gold_path)])
    if df.empty:
        return {
            "days_covered": 0,
            "total_revenue": 0.0,
            "total_transactions": 0,
            "avg_daily_revenue": 0.0,
        }
    row = df.iloc[0]
    return {
        "days_covered": int(row["days_covered"]),
        "total_revenue": float(row["total_revenue"]),
        "total_transactions": int(row["total_transactions"]),
        "avg_daily_revenue": float(row["avg_daily_revenue"]),
    }
