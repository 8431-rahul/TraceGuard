"""Chunked scale dataset generator & reproducible DuckDB-vs-Spark benchmarking."""

from __future__ import annotations

import json
import random
import statistics
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from traceguard.config.loader import TraceGuardConfig
from traceguard.generators.synthetic_data import (
    CUSTOMER_SEGMENT_WEIGHTS,
    CUSTOMER_SEGMENTS,
    DEFAULT_REFERENCE_TIME,
    MERCHANT_IDS,
    ORDER_STATUS_WEIGHTS,
    ORDER_STATUSES,
    PAYMENT_METHOD_WEIGHTS,
    PAYMENT_METHODS,
)
from traceguard.spark_engine.config import resolve_spark_paths
from traceguard.spark_engine.metrics import SparkMetadataRepository, get_process_rss_mb, utc_now_iso
from traceguard.spark_engine.session import get_or_create_spark_session
from traceguard.spark_engine.transforms import build_gold_daily_revenue


def generate_scale_benchmark_dataset(
    config: TraceGuardConfig,
    *,
    num_orders: int | None = None,
    seed: int | None = None,
    allow_custom_size: bool = False,
) -> dict[str, Any]:
    """Generate deterministic scale Parquet datasets in bounded memory chunks.

    Writes exclusively under ``data/spark_benchmarks/`` so Phase 1 CSVs are never altered.
    """
    sc_cfg = config.spark_config.scale_data
    orders_target = num_orders if num_orders is not None else sc_cfg.default_orders
    if not allow_custom_size and orders_target not in sc_cfg.supported_order_counts:
        raise ValueError(
            f"Unsupported orders count {orders_target}. "
            f"Choose one of {sc_cfg.supported_order_counts}."
        )
    used_seed = seed if seed is not None else sc_cfg.default_seed
    cust_target = max(
        sc_cfg.min_customers,
        min(sc_cfg.max_customers, int(orders_target * sc_cfg.default_customers_ratio)),
    )
    chunk_size = sc_cfg.chunk_size
    days = sc_cfg.days
    ref_time = DEFAULT_REFERENCE_TIME

    paths = resolve_spark_paths(config)
    ds_dir = paths.benchmarks_data_dir / f"orders_{orders_target}_seed_{used_seed}"
    ds_dir.mkdir(parents=True, exist_ok=True)
    customers_pq = ds_dir / "customers.parquet"
    orders_pq = ds_dir / "orders.parquet"
    manifest_json = ds_dir / "manifest.json"

    t0 = time.perf_counter()
    rng = random.Random(used_seed)

    # 1. Generate customers in bounded chunks without building huge monoliths in RAM
    reg_end = ref_time - timedelta(days=days)
    reg_start = reg_end - timedelta(days=365)
    reg_span = max(int((reg_end - reg_start).total_seconds()), 1)

    cust_schema = pa.schema(
        [
            ("customer_id", pa.string()),
            ("customer_name", pa.string()),
            ("email", pa.string()),
            ("city", pa.string()),
            ("registration_date", pa.timestamp("us", tz="UTC")),
            ("customer_segment", pa.string()),
        ]
    )
    cities = [
        "Austin",
        "Seattle",
        "Chicago",
        "Boston",
        "Denver",
        "San Diego",
        "Atlanta",
        "Portland",
    ]
    cust_ids_all: list[str] = []
    writer_c = pq.ParquetWriter(customers_pq, cust_schema, compression="snappy")
    try:
        for start_idx in range(1, cust_target + 1, chunk_size):
            end_idx = min(start_idx + chunk_size - 1, cust_target)
            chunk_rows: list[dict[str, Any]] = []
            for i in range(start_idx, end_idx + 1):
                cid = f"CUST-{i:06d}"
                cust_ids_all.append(cid)
                seg = rng.choices(CUSTOMER_SEGMENTS, weights=CUSTOMER_SEGMENT_WEIGHTS, k=1)[0]
                reg_dt = reg_start + timedelta(seconds=rng.randint(0, reg_span))
                chunk_rows.append(
                    {
                        "customer_id": cid,
                        "customer_name": f"Synthetic Customer {i}",
                        "email": f"customer.{i}@synthetic.traceguard.local",
                        "city": cities[i % len(cities)],
                        "registration_date": reg_dt,
                        "customer_segment": seg,
                    }
                )
            tbl_c = pa.Table.from_pylist(chunk_rows, schema=cust_schema)
            writer_c.write_table(tbl_c)
    finally:
        writer_c.close()

    # 2. Generate orders in bounded chunks preserving exact customer FK integrity
    ord_schema = pa.schema(
        [
            ("order_id", pa.string()),
            ("customer_id", pa.string()),
            ("transaction_amount", pa.float64()),
            ("order_status", pa.string()),
            ("payment_method", pa.string()),
            ("order_timestamp", pa.timestamp("us", tz="UTC")),
            ("merchant_id", pa.string()),
        ]
    )
    win_start = (ref_time - timedelta(days=days - 1)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    win_span = max(int((ref_time - win_start).total_seconds()), 1)

    ord_rng = random.Random(used_seed + 1000)
    writer_o = pq.ParquetWriter(orders_pq, ord_schema, compression="snappy")
    try:
        for start_idx in range(1, orders_target + 1, chunk_size):
            end_idx = min(start_idx + chunk_size - 1, orders_target)
            chunk_rows = []
            for i in range(start_idx, end_idx + 1):
                cid = cust_ids_all[ord_rng.randrange(cust_target)]
                raw_amt = ord_rng.lognormvariate(4.15, 0.72)
                amt = round(min(max(raw_amt, 5.0), 4500.0), 2)
                status = ord_rng.choices(ORDER_STATUSES, weights=ORDER_STATUS_WEIGHTS, k=1)[0]
                pmeth = ord_rng.choices(PAYMENT_METHODS, weights=PAYMENT_METHOD_WEIGHTS, k=1)[0]
                merch = ord_rng.choice(MERCHANT_IDS)
                ots = win_start + timedelta(seconds=ord_rng.randint(0, win_span))
                chunk_rows.append(
                    {
                        "order_id": f"ORD-{i:07d}",
                        "customer_id": cid,
                        "transaction_amount": amt,
                        "order_status": status,
                        "payment_method": pmeth,
                        "order_timestamp": ots,
                        "merchant_id": merch,
                    }
                )
            tbl_o = pa.Table.from_pylist(chunk_rows, schema=ord_schema)
            writer_o.write_table(tbl_o)
    finally:
        writer_o.close()

    elapsed_s = round(time.perf_counter() - t0, 3)
    manifest = {
        "orders_count": orders_target,
        "customers_count": cust_target,
        "seed": used_seed,
        "days": days,
        "chunk_size": chunk_size,
        "customers_path": str(customers_pq),
        "orders_path": str(orders_pq),
        "customers_size_mb": round(customers_pq.stat().st_size / (1024 * 1024), 2),
        "orders_size_mb": round(orders_pq.stat().st_size / (1024 * 1024), 2),
        "business_data_provenance": "SYNTHETIC_DEMO",
        "execution_provenance": "SIMULATED_TELEMETRY",
        "elapsed_seconds": elapsed_s,
        "peak_python_rss_mb": get_process_rss_mb(),
        "created_timestamp": utc_now_iso(),
    }
    manifest_json.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def _run_duckdb_gold_once(customers_pq: Path, orders_pq: Path, out_pq: Path) -> pd.DataFrame:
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
    conn = duckdb.connect(":memory:")
    try:
        df = conn.execute(sql, [str(orders_pq), str(customers_pq)]).df()
    finally:
        conn.close()
    out_pq.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out_pq, engine="pyarrow", index=False)
    return df


def run_duckdb_vs_spark_benchmark(
    config: TraceGuardConfig,
    *,
    orders_count: int | None = None,
    seed: int | None = None,
    trials: int | None = None,
    warmup: int | None = None,
    allow_custom_size: bool = False,
) -> dict[str, Any]:
    """Benchmark DuckDB vs Apache Spark local[2] on equivalent Gold mart aggregation."""
    b_cfg = config.spark_config.benchmark
    s_cfg = config.spark_config.scale_data
    n_orders = orders_count if orders_count is not None else b_cfg.default_orders
    used_seed = seed if seed is not None else s_cfg.default_seed
    n_trials = trials if trials is not None else b_cfg.measured_trials
    n_warmup = warmup if warmup is not None else b_cfg.warmup_runs

    paths = resolve_spark_paths(config)
    ds_dir = paths.benchmarks_data_dir / f"orders_{n_orders}_seed_{used_seed}"
    customers_pq = ds_dir / "customers.parquet"
    orders_pq = ds_dir / "orders.parquet"
    if not customers_pq.is_file() or not orders_pq.is_file():
        manifest = generate_scale_benchmark_dataset(
            config,
            num_orders=n_orders,
            seed=used_seed,
            allow_custom_size=allow_custom_size,
        )
        n_customers = int(manifest["customers_count"])
    else:
        n_customers = pq.ParquetFile(customers_pq).metadata.num_rows

    bench_tag = f"bench_{n_orders}_{uuid.uuid4().hex[:6]}"
    duck_out = paths.benchmark_reports_dir / f"{bench_tag}_duckdb.parquet"
    spark_out = paths.benchmark_reports_dir / f"{bench_tag}_spark_parquet"

    # Warmup & measured DuckDB trials
    for _ in range(n_warmup):
        _run_duckdb_gold_once(customers_pq, orders_pq, duck_out)

    duck_times: list[float] = []
    duck_df = pd.DataFrame()
    for _ in range(n_trials):
        t0 = time.perf_counter()
        duck_df = _run_duckdb_gold_once(customers_pq, orders_pq, duck_out)
        duck_times.append(round(time.perf_counter() - t0, 4))

    # Spark session startup (measured separately from warm execution trials!)
    t_sess0 = time.perf_counter()
    spark, _, _ = get_or_create_spark_session(config)
    spark_session_init_s = round(time.perf_counter() - t_sess0, 4)

    def _run_spark_once() -> tuple[pd.DataFrame, int, str]:
        c_sp = spark.read.parquet(customers_pq.resolve().as_uri())
        o_sp = spark.read.parquet(orders_pq.resolve().as_uri())
        parts = o_sp.rdd.getNumPartitions()
        gold_sp = build_gold_daily_revenue(c_sp, o_sp)
        plan_str = str(gold_sp._jdf.queryExecution().executedPlan().toString())
        gold_sp.write.mode("overwrite").parquet(spark_out.resolve().as_uri())
        return gold_sp.toPandas(), parts, plan_str[:1500]

    # Warmup Spark trials
    spark_warmup_times: list[float] = []
    for _ in range(n_warmup):
        t0 = time.perf_counter()
        _run_spark_once()
        spark_warmup_times.append(round(time.perf_counter() - t0, 4))

    spark_times: list[float] = []
    spark_df = pd.DataFrame()
    spark_partitions = 0
    exec_plan_snippet = ""
    for _ in range(n_trials):
        t0 = time.perf_counter()
        spark_df, spark_partitions, exec_plan_snippet = _run_spark_once()
        spark_times.append(round(time.perf_counter() - t0, 4))

    # Reconcile DuckDB vs Spark benchmark outputs cleanly
    duck_df["order_date"] = duck_df["order_date"].astype(str).str[:10]
    spark_df["order_date"] = spark_df["order_date"].astype(str).str[:10]
    duck_df = duck_df.sort_values("order_date").reset_index(drop=True)
    spark_df = spark_df.sort_values("order_date").reset_index(drop=True)
    duck_rev = round(float(duck_df["daily_revenue"].sum()), 2) if not duck_df.empty else 0.0
    spark_rev = round(float(spark_df["daily_revenue"].sum()), 2) if not spark_df.empty else 0.0
    merged = (
        duck_df.merge(spark_df, on="order_date", suffixes=("_d", "_s"))
        if len(duck_df) == len(spark_df) and not duck_df.empty
        else pd.DataFrame()
    )
    max_rev_diff = (
        float((merged["daily_revenue_d"] - merged["daily_revenue_s"]).abs().max())
        if not merged.empty
        else 999.0
    )
    reconcile_ok = (
        len(duck_df) == len(spark_df)
        and abs(duck_rev - spark_rev) <= b_cfg.revenue_tolerance
        and max_rev_diff <= b_cfg.revenue_tolerance
    )

    duck_avg = round(statistics.mean(duck_times), 4)
    duck_med = round(statistics.median(duck_times), 4)
    duck_p95 = round(max(duck_times), 4)
    spark_avg = round(statistics.mean(spark_times), 4)
    spark_med = round(statistics.median(spark_times), 4)
    spark_p95 = round(max(spark_times), 4)
    duck_rps = round(n_orders / max(duck_avg, 0.0001), 2)
    spark_rps = round(n_orders / max(spark_avg, 0.0001), 2)
    faster_engine = "DuckDB" if duck_med <= spark_med else "Spark"
    spark_out_bytes = (
        sum(f.stat().st_size for f in spark_out.rglob("*.parquet")) if spark_out.exists() else 0
    )
    duck_out_bytes = duck_out.stat().st_size if duck_out.is_file() else 0

    peak_rss_mb = get_process_rss_mb()
    paths.benchmark_reports_dir.mkdir(parents=True, exist_ok=True)
    report_file = paths.benchmark_reports_dir / f"{bench_tag}_report.json"

    payload: dict[str, Any] = {
        "orders_count": n_orders,
        "scale_tier_orders": n_orders,
        "customers_count": n_customers,
        "seed": used_seed,
        "warmup_runs": n_warmup,
        "measured_trials": n_trials,
        "duckdb_trial_seconds": duck_times,
        "duckdb_avg_seconds": duck_avg,
        "duckdb_median_seconds": duck_med,
        "duckdb_median_s": duck_med,
        "duckdb_p95_s": duck_p95,
        "duckdb_throughput_rps": duck_rps,
        "duckdb_rows_per_sec": duck_rps,
        "duckdb_rows_out": len(duck_df),
        "duckdb_output_rows": len(duck_df),
        "duckdb_output_kb": round(duck_out_bytes / 1024.0, 2),
        "spark_session_init_seconds": spark_session_init_s,
        "spark_warmup_seconds": spark_warmup_times,
        "spark_trial_seconds": spark_times,
        "spark_avg_seconds": spark_avg,
        "spark_median_seconds": spark_med,
        "spark_median_s": spark_med,
        "spark_p95_s": spark_p95,
        "spark_throughput_rps": spark_rps,
        "spark_rows_per_sec": spark_rps,
        "spark_rows_out": len(spark_df),
        "spark_output_rows": len(spark_df),
        "spark_output_kb": round(spark_out_bytes / 1024.0, 2),
        "spark_partitions": spark_partitions,
        "spark_shuffle_partitions_configured": config.spark_config.spark.sql_shuffle_partitions,
        "faster_engine": faster_engine,
        "reconciliation_passed": reconcile_ok,
        "duckdb_total_revenue": duck_rev,
        "spark_total_revenue": spark_rev,
        "max_daily_revenue_diff": round(max_rev_diff, 6),
        "max_revenue_diff": round(max_rev_diff, 6),
        "peak_python_rss_mb": peak_rss_mb,
        "execution_plan_snippet": exec_plan_snippet,
        "report_path": str(report_file),
        "execution_provenance": "SIMULATED_TELEMETRY",
        "business_data_provenance": "SYNTHETIC_DEMO",
        "interpretation_note": (
            "Spark runs in single-machine local[2] mode on a 16 GB laptop "
            "(not a multi-node cluster). JVM startup, Catalyst planning, shuffle "
            "boundaries, and local disk serialization add overhead that in-process "
            "C++ vectorized DuckDB avoids for sub-million-row local data."
        ),
        "created_at": datetime.now(UTC).isoformat(),
    }
    report_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    (paths.benchmark_reports_dir / "latest_benchmark.json").write_text(
        json.dumps(payload, indent=2), encoding="utf-8"
    )
    bench_id = SparkMetadataRepository(config.storage.metadata_db).record_benchmark(payload)
    payload["benchmark_id"] = bench_id
    return payload
