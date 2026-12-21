"""Phase 7A tests — Apache Spark 4.1.4, Apache Iceberg 1.12.0, Windows compatibility, & parity."""

from __future__ import annotations

import shutil
import sqlite3
from pathlib import Path

import pandas as pd
import pytest
from pyspark.sql import SparkSession
from streamlit.testing.v1 import AppTest
from typer.testing import CliRunner

from traceguard.cli import app as main_cli_app
from traceguard.config.loader import TraceGuardConfig, load_config
from traceguard.generators.synthetic_data import generate_demo_data
from traceguard.metadata.database import initialize_database
from traceguard.metadata.lineage_repository import LineageMetadataRepository
from traceguard.pipelines.runner import run_all_pipelines
from traceguard.spark_engine.config import (
    ICEBERG_TABLES,
    KAFKA_CONNECTOR_JARS,
    SparkResolvedPaths,
    resolve_spark_paths,
)
from traceguard.spark_engine.iceberg_catalog import IcebergCatalogManager
from traceguard.spark_engine.metrics import SparkMetadataRepository
from traceguard.spark_engine.runtime import check_java_runtime, inspect_spark_runtime_status
from traceguard.spark_engine.service import SparkLakehouseService
from traceguard.spark_engine.session import (
    get_or_create_spark_session,
    stop_active_spark_session,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
runner = CliRunner()


def _prepare_isolated_project(base_dir: Path, *, days: int = 5) -> TraceGuardConfig:
    shutil.copytree(PROJECT_ROOT / "config", base_dir / "config")
    # Adjust record_count thresholds in the temp config so small test batches succeed cleanly
    qr_path = base_dir / "config" / "quality_rules.yaml"
    qr_text = qr_path.read_text(encoding="utf-8")
    for old, new in [
        ("warning_min: 4500", "warning_min: 10"),
        ("fail_min: 4000", "fail_min: 10"),
        ("warning_min: 25000", "warning_min: 10"),
        ("fail_min: 20000", "fail_min: 10"),
        ("warning_min: 20", "warning_min: 1"),
    ]:
        qr_text = qr_text.replace(old, new)
    qr_path.write_text(qr_text, encoding="utf-8")

    cfg = load_config(base_dir)
    cfg.storage.ensure_directories()
    initialize_database(cfg.storage.metadata_db)
    generate_demo_data(cfg.storage.raw_dir, seed=101, days=days, num_customers=60, num_orders=250)
    run_all_pipelines(config=cfg)
    return cfg


# ==============================================================================
# FAST UNIT, CONFIG, CLI & DASHBOARD TESTS (NO JVM STARTUP)
# ==============================================================================


def test_spark_config_loaded_and_paths_resolved(tmp_path: Path) -> None:
    shutil.copytree(PROJECT_ROOT / "config", tmp_path / "config")
    cfg = load_config(tmp_path)
    assert cfg.spark_config.spark.master == "local[2]"
    assert cfg.spark_config.spark.driver_memory == "2g"
    assert cfg.spark_config.spark.sql_shuffle_partitions == 4
    assert cfg.spark_config.iceberg.catalog_name == "traceguard"
    assert cfg.spark_config.iceberg.catalog_type == "hadoop"
    assert cfg.spark_config.iceberg.iceberg_version == "1.12.0"
    assert 250_000 in cfg.spark_config.scale_data.supported_order_counts

    paths = resolve_spark_paths(cfg)
    expected_wh = (tmp_path / "data" / "lakehouse" / "warehouse").resolve()
    assert paths.warehouse_dir == expected_wh
    assert paths.warehouse_uri == expected_wh.as_uri()
    assert paths.warehouse_uri.startswith("file:///")
    assert paths.iceberg_jar.name == "org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar"
    assert paths.bare_local_fs_jar.name == "hadoop-bare-naked-local-fs-0.1.0.jar"
    assert tuple(p.name for p in paths.kafka_connector_jars) == KAFKA_CONNECTOR_JARS


def test_java_and_runtime_diagnostics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shutil.copytree(PROJECT_ROOT / "config", tmp_path / "config")
    cfg = load_config(tmp_path)

    # Verify check_java_runtime parsing deterministically without requiring host Java
    class _FakeProc:
        returncode = 0
        stdout = ""
        stderr = 'openjdk version "21.0.5" 2024-10-15 LTS\nOpenJDK Runtime Environment'

    monkeypatch.setattr(
        "traceguard.spark_engine.runtime.subprocess.run",
        lambda *a, **k: _FakeProc(),
    )
    java_info = check_java_runtime(min_version=17)
    assert java_info["available"] is True
    assert java_info["major_version"] == 21

    # Prepare isolated temporary JAR paths independent of host ~/.ivy2.5.2 or .cache
    ivy_dir = tmp_path / "ivy_jars"
    cache_dir = tmp_path / "spark_jars"
    ivy_dir.mkdir(parents=True, exist_ok=True)
    cache_dir.mkdir(parents=True, exist_ok=True)

    iceberg_jar = ivy_dir / "org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar"
    bare_jar = cache_dir / "hadoop-bare-naked-local-fs-0.1.0.jar"
    kafka_jars = tuple(cache_dir / name for name in KAFKA_CONNECTOR_JARS)

    fake_paths = SparkResolvedPaths(
        warehouse_dir=(tmp_path / "data" / "lakehouse" / "warehouse").resolve(),
        warehouse_uri=(tmp_path / "data" / "lakehouse" / "warehouse").resolve().as_uri(),
        iceberg_jar=iceberg_jar,
        bare_local_fs_jar=bare_jar,
        kafka_connector_jars=kafka_jars,
        checkpoint_base_dir=(tmp_path / "data" / "lakehouse" / "checkpoints").resolve(),
        quarantine_dir=(tmp_path / "data" / "lakehouse" / "quarantine").resolve(),
        benchmarks_data_dir=(tmp_path / "data" / "spark_benchmarks").resolve(),
        benchmark_reports_dir=(tmp_path / "data" / "lakehouse" / "benchmarks").resolve(),
    )
    monkeypatch.setattr(
        "traceguard.spark_engine.runtime.resolve_spark_paths",
        lambda _c: fake_paths,
    )
    monkeypatch.setattr(
        "traceguard.spark_engine.runtime.importlib.metadata.version",
        lambda pkg: {"pyspark": "4.1.4", "py4j": "0.10.9.9"}[pkg],
    )

    # 1. Complete prerequisites -> ready=True and streaming_jars_ready=True
    for jar in (iceberg_jar, bare_jar, *kafka_jars):
        jar.write_bytes(b"placeholder-jar")

    rt_ok = inspect_spark_runtime_status(cfg)
    assert rt_ok["ready"] is True
    assert rt_ok["streaming_jars_ready"] is True
    assert rt_ok["pyspark_version"] == "4.1.4"
    assert rt_ok["py4j_version"] == "0.10.9.9"
    assert rt_ok["bare_local_fs_jar_exists"] is True
    assert rt_ok["iceberg_jar_exists"] is True
    assert rt_ok["missing_prerequisites"] == []

    # 2. Missing Iceberg JAR -> ready=False with clear diagnostic
    iceberg_jar.unlink()
    rt_no_iceberg = inspect_spark_runtime_status(cfg)
    assert rt_no_iceberg["ready"] is False
    assert rt_no_iceberg["streaming_jars_ready"] is False
    assert rt_no_iceberg["iceberg_jar_exists"] is False
    assert any(
        "Missing Iceberg runtime JAR" in msg and iceberg_jar.name in msg
        for msg in rt_no_iceberg["missing_prerequisites"]
    )

    # 3. Missing one or more Kafka connector JARs -> streaming_jars_ready=False & named
    iceberg_jar.write_bytes(b"placeholder-jar")
    missing_kafka = (kafka_jars[1], kafka_jars[2])
    for jar in missing_kafka:
        jar.unlink()

    rt_no_kafka = inspect_spark_runtime_status(cfg)
    assert rt_no_kafka["ready"] is True
    assert rt_no_kafka["streaming_jars_ready"] is False
    for jar in missing_kafka:
        assert rt_no_kafka["kafka_connector_jars"][jar.name] is False
        assert any(
            "Missing Kafka connector JAR" in msg and jar.name in msg
            for msg in rt_no_kafka["missing_prerequisites"]
        )


def test_scale_generator_validation_and_chunked_output(tmp_path: Path) -> None:
    shutil.copytree(PROJECT_ROOT / "config", tmp_path / "config")
    cfg = load_config(tmp_path)
    initialize_database(cfg.storage.metadata_db)
    svc = SparkLakehouseService(cfg)

    with pytest.raises(ValueError, match="Unsupported orders count"):
        svc.generate_scale_data(orders_count=12345, seed=42, allow_custom_size=False)

    res = svc.generate_scale_data(orders_count=1500, seed=42, allow_custom_size=True)
    assert res["orders_count"] == 1500
    assert res["customers_count"] >= 200
    assert Path(res["orders_path"]).is_file()
    assert Path(res["customers_path"]).is_file()
    assert res["execution_provenance"] == "SIMULATED_TELEMETRY"
    assert res["business_data_provenance"] == "SYNTHETIC_DEMO"


def test_cli_spark_status_and_generate_data(tmp_path: Path) -> None:
    shutil.copytree(PROJECT_ROOT / "config", tmp_path / "config")
    initialize_database(load_config(tmp_path).storage.metadata_db)

    status_res = runner.invoke(
        main_cli_app, ["spark", "status", "--project-root", str(tmp_path)]
    )
    assert status_res.exit_code == 0, status_res.output
    assert "Ready to Start Spark" in status_res.output
    assert "BareLocalFileSystem" in status_res.output

    gen_res = runner.invoke(
        main_cli_app,
        [
            "spark",
            "generate-data",
            "--orders",
            "500",
            "--allow-custom-size",
            "--seed",
            "9",
            "--project-root",
            str(tmp_path),
        ],
    )
    assert gen_res.exit_code == 0, gen_res.output
    assert "Generated Spark scale dataset" in gen_res.output


def test_dashboard_section_k_renders_without_starting_spark() -> None:
    stop_active_spark_session()
    app_path = PROJECT_ROOT / "src/traceguard/dashboard/app.py"
    at = AppTest.from_file(str(app_path), default_timeout=30)
    at.run()
    assert not at.exception
    headers = [h.value for h in at.header]
    assert any("K. Big Data & Lakehouse Operations" in h for h in headers)
    assert SparkSession.getActiveSession() is None


# ==============================================================================
# END-TO-END SPARK + APACHE ICEBERG INTEGRATION TESTS (ISOLATED TMP_PATH)
# ==============================================================================


@pytest.fixture(scope="module")
def spark_lakehouse_env(tmp_path_factory: pytest.TempPathFactory):
    """Run shared Spark + Iceberg integration setup once per module for 16 GB speed."""
    stop_active_spark_session()
    base_dir = tmp_path_factory.mktemp("tg_phase7a_spark")
    cfg = _prepare_isolated_project(base_dir)
    spark, paths, session_info = get_or_create_spark_session(cfg, app_name_suffix="test")
    IcebergCatalogManager(spark, cfg).ensure_core_tables()
    yield cfg, spark, paths, session_info
    stop_active_spark_session()


def test_spark_session_bare_local_fs_and_catalog_tables(spark_lakehouse_env) -> None:
    cfg, spark, paths, session_info = spark_lakehouse_env
    assert session_info["selected_bare_local_fs"] is True
    assert "BareLocalFileSystem" in session_info["fs_class_for_file_scheme"]
    assert "NakedLocalFileSystem" in session_info["raw_fs_class_for_file_scheme"]
    assert spark.conf.get("spark.driver.host") == "127.0.0.1"
    assert spark.sql("SELECT 1 AS v").collect()[0]["v"] == 1

    mgr = IcebergCatalogManager(spark, cfg)
    mgr.ensure_core_tables()
    listed = {r["table_name"] for r in mgr.list_tables()}
    expected = {f"{cfg.spark_config.iceberg.catalog_name}.{k}" for k in ICEBERG_TABLES}
    assert expected.issubset(listed)


def test_gold_table_date_partitioning_configured(spark_lakehouse_env) -> None:
    cfg, spark, _, _ = spark_lakehouse_env
    cat = cfg.spark_config.iceberg.catalog_name
    desc_rows = [
        f"{r['col_name']} | {r['data_type']}"
        for r in spark.sql(f"DESCRIBE TABLE EXTENDED {cat}.gold.daily_revenue").collect()
    ]
    joined = "\n".join(desc_rows)
    assert "months(order_date)" in joined

    ord_desc = "\n".join(
        f"{r['col_name']} | {r['data_type']}"
        for r in spark.sql(f"DESCRIBE TABLE EXTENDED {cat}.silver.orders").collect()
    )
    assert "months(order_timestamp)" in ord_desc


def test_spark_batch_bronze_silver_gold_and_duckdb_reconciliation(spark_lakehouse_env) -> None:
    cfg, spark, _, _ = spark_lakehouse_env
    svc = SparkLakehouseService(cfg)

    # Record Phase 1 parquet file mtime to prove Phase 1 files remain untouched
    phase1_gold = cfg.storage.gold_dir / "daily_revenue.parquet"
    mtime_before = phase1_gold.stat().st_mtime_ns

    res = svc.run_batch(reconcile_duckdb=True, stop_after=False)
    assert res["status"] == "SUCCESS"
    assert res["customers"]["bronze_count"] == 60
    assert res["customers"]["silver_count"] == 60
    assert res["orders"]["bronze_count"] == 250
    assert res["orders"]["silver_count"] == 250
    assert res["daily_revenue"]["gold_count"] >= 1

    rec = res["daily_revenue"]["reconciliation"]
    assert rec["passed"] is True
    assert rec["status"] == "PASSED"
    assert rec["max_daily_revenue_diff"] <= cfg.spark_config.benchmark.revenue_tolerance
    assert rec["duckdb_total_transactions"] == 250
    assert rec["spark_total_transactions"] == 250
    assert phase1_gold.stat().st_mtime_ns == mtime_before


def test_bronze_preserves_provenance_and_silver_quarantines_bad_rows(
    spark_lakehouse_env, tmp_path: Path
) -> None:
    cfg, spark, _, _ = spark_lakehouse_env
    cat = cfg.spark_config.iceberg.catalog_name

    # Verify Bronze metadata columns exist
    b_cols = [f.name for f in spark.table(f"{cat}.bronze.orders").schema.fields]
    for col in (
        "ingested_at",
        "execution_provenance",
        "business_data_provenance",
    ):
        assert col in b_cols

    # Feed a dirty orders CSV with invalid amount and missing customer_id
    raw_df = pd.read_csv(cfg.storage.raw_dir / "orders.csv")
    dirty_df = raw_df.copy()
    dirty_df.loc[0, "transaction_amount"] = -50.0
    dirty_df.loc[1, "customer_id"] = None
    dirty_csv = tmp_path / "dirty_orders.csv"
    dirty_df.to_csv(dirty_csv, index=False)

    svc = SparkLakehouseService(cfg)
    out = svc.pipelines.run_orders_ingestion(source_csv=dirty_csv, enforce_quality_gate=False)
    assert out["bronze_count"] == len(dirty_df)
    assert out["quarantine_count"] >= 2
    assert out["silver_count"] == len(dirty_df) - out["quarantine_count"]
    quarantine_files = list(
        (cfg.project_root / "data/lakehouse/quarantine/orders_quarantine").glob("*.parquet")
    )
    assert len(quarantine_files) >= 1

    # Restore clean orders into Silver for downstream consistency
    svc.pipelines.run_orders_ingestion(enforce_quality_gate=True)


def test_iceberg_snapshots_and_time_travel_version_as_of(spark_lakehouse_env) -> None:
    cfg, _, _, _ = spark_lakehouse_env
    svc = SparkLakehouseService(cfg)
    # Also generate a second snapshot before asserting len(snaps) >= 2
    svc.pipelines.run_orders_ingestion(enforce_quality_gate=True)
    snaps = svc.list_snapshots("silver.orders", limit=10, stop_after=False)
    assert len(snaps) >= 2
    older_snap = snaps[-1]["snapshot_id"]
    tt = svc.time_travel("silver.orders", older_snap, limit=5, stop_after=False)
    assert tt["snapshot_id"] == older_snap
    assert tt["historical_row_count"] > 0
    assert len(tt["sample_rows"]) > 0


def test_iceberg_schema_evolution_and_sqlite_audit(spark_lakehouse_env) -> None:
    cfg, _, _, _ = spark_lakehouse_env
    svc = SparkLakehouseService(cfg)

    with pytest.raises(ValueError, match="Unsupported column type"):
        svc.evolve_schema(
            "silver.orders",
            column_name="bad_col",
            column_type="MAP<STRING,STRING>",
            stop_after=False,
        )

    evo = svc.evolve_schema(
        "silver.orders",
        column_name="data_quality_tag",
        column_type="STRING",
        stop_after=False,
    )
    assert evo["status"] == "EVOLVED"
    assert any(col["name"] == "data_quality_tag" for col in evo["new_schema"])

    # Applying same column again is cleanly idempotent ALREADY_EXISTS
    noop = svc.evolve_schema(
        "silver.orders",
        column_name="data_quality_tag",
        column_type="STRING",
        stop_after=False,
    )
    assert noop["status"] == "ALREADY_EXISTS"

    history = SparkMetadataRepository(cfg.storage.metadata_db).list_schema_history(limit=10)
    assert any(h["column_name"] == "data_quality_tag" for h in history)


def test_duckdb_vs_spark_benchmark_and_maintenance_preview(spark_lakehouse_env) -> None:
    cfg, _, _, _ = spark_lakehouse_env
    svc = SparkLakehouseService(cfg)

    svc.generate_scale_data(orders_count=2000, seed=42, allow_custom_size=True)
    bench = svc.run_benchmark(
        orders_count=2000,
        seed=42,
        trials=2,
        warmup=0,
        allow_custom_size=True,
        stop_after=False,
    )
    assert bench["scale_tier_orders"] == 2000
    assert bench["reconciliation_passed"] is True
    assert bench["duckdb_median_s"] > 0
    assert bench["spark_median_s"] > 0
    assert bench["faster_engine"] in {"DuckDB", "Spark"}
    assert Path(bench["report_path"]).is_file()
    latest = svc.latest_benchmark_report()
    assert latest is not None and latest["scale_tier_orders"] == 2000

    maint = svc.maintenance_preview("gold.daily_revenue", stop_after=False)
    assert maint["snapshot_count"] >= 1
    assert maint["data_file_count"] >= 1
    assert maint["dry_run_recommendations"]["destructive_action_executed"] is False


def test_phase3_lineage_receives_distinct_iceberg_datasets_and_versions(
    spark_lakehouse_env,
) -> None:
    cfg, _, _, _ = spark_lakehouse_env
    lrepo = LineageMetadataRepository(cfg.storage.metadata_db)
    datasets = lrepo.list_datasets()
    by_id = {d["dataset_id"]: d for d in datasets}

    # Phase 1 Parquet datasets stay registered with parquet/csv format and local paths
    assert "silver.orders" in by_id
    assert by_id["silver.orders"]["file_format"] == "parquet"

    # Phase 7A Iceberg datasets use distinct iceberg.* IDs and iceberg:// URIs
    cat = cfg.spark_config.iceberg.catalog_name
    for key in (
        "bronze.customers",
        "bronze.orders",
        "silver.customers",
        "silver.orders",
        "gold.daily_revenue",
    ):
        ds_id = f"iceberg.{cat}.{key}"
        assert ds_id in by_id
        assert by_id[ds_id]["file_format"] == "parquet"
        assert by_id[ds_id]["canonical_path"].startswith(f"iceberg://{cat}/")

    gold_versions = lrepo.list_dataset_versions(f"iceberg.{cat}.gold.daily_revenue", limit=10)
    assert len(gold_versions) >= 1
    assert str(gold_versions[0]["content_fingerprint"]).startswith("iceberg_snapshot:")

    with sqlite3.connect(cfg.storage.metadata_db) as conn:
        spark_runs = conn.execute("SELECT COUNT(*) FROM lakehouse_pipeline_runs").fetchone()[0]
        assert spark_runs >= 3
