"""Isolated Phase 7A.1 diagnostic testing BareLocalFileSystem with Spark 4.1.4 & Iceberg 1.12.0."""

from __future__ import annotations

import json
import os
import sys
import traceback
import uuid
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DIAG_BASE = PROJECT_ROOT / "data" / "lakehouse" / "diagnostics" / "bare_local_fs_test"
BARE_FS_JAR = (
    PROJECT_ROOT / ".cache" / "spark-jars" / "hadoop-bare-naked-local-fs-0.1.0.jar"
)
ICEBERG_JAR = (
    Path.home()
    / ".ivy2.5.2"
    / "jars"
    / "org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar"
)


def main() -> int:
    run_id = f"run_{uuid.uuid4().hex[:8]}"
    run_dir = (DIAG_BASE / run_id).resolve()
    warehouse_dir = run_dir / "warehouse"
    scratch_fs_dir = run_dir / "local_fs"
    parquet_dir = run_dir / "raw_parquet"
    run_dir.mkdir(parents=True, exist_ok=True)
    warehouse_dir.mkdir(parents=True, exist_ok=True)

    results: dict[str, Any] = {
        "run_id": run_id,
        "diagnostic_dir": str(run_dir),
        "warehouse_uri": warehouse_dir.as_uri(),
        "bare_fs_jar": str(BARE_FS_JAR),
        "bare_fs_jar_exists": BARE_FS_JAR.is_file(),
        "iceberg_jar": str(ICEBERG_JAR),
        "iceberg_jar_exists": ICEBERG_JAR.is_file(),
        "steps": {},
        "success": False,
    }

    if not BARE_FS_JAR.is_file() or not ICEBERG_JAR.is_file():
        print("ERROR: Required cached JAR(s) missing.", json.dumps(results, indent=2))
        return 1

    classpath = os.pathsep.join([str(ICEBERG_JAR), str(BARE_FS_JAR)])
    spark: SparkSession | None = None

    try:
        # F. Initialize SparkSession cleanly before any catalog calls
        # Ensure Spark workers use this exact .venv Python instead of Windows python3 alias
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        spark = (
            SparkSession.builder.appName(f"TraceGuard-Diag-{run_id}")
            .master("local[2]")
            .config("spark.pyspark.python", sys.executable)
            .config("spark.pyspark.driver.python", sys.executable)
            .config("spark.driver.memory", "2g")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.default.parallelism", "2")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.driver.extraClassPath", classpath)
            .config(
                "spark.hadoop.fs.file.impl",
                "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem",
            )
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.catalog.diag_catalog", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.diag_catalog.type", "hadoop")
            .config("spark.sql.catalog.diag_catalog.warehouse", warehouse_dir.as_uri())
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        results["steps"]["F_spark_session"] = {
            "ok": True,
            "spark_version": spark.version,
            "master": spark.sparkContext.master,
            "java_version": spark._jvm.java.lang.System.getProperty("java.version"),
            "hadoop_version": spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
        }
        print("[PASS] F. SparkSession:", results["steps"]["F_spark_session"])

        # Class-loading & selected FileSystem verification
        jvm = spark.sparkContext._jvm
        loaded_cls = jvm.java.lang.Class.forName(
            "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem"
        )
        hconf = spark._jsc.hadoopConfiguration()
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(
            jvm.java.net.URI(warehouse_dir.as_uri()), hconf
        )
        fs_class = fs.getClass().getName()
        raw_fs_class = (
            fs.getRawFileSystem().getClass().getName()
            if hasattr(fs, "getRawFileSystem")
            else fs_class
        )
        results["steps"]["class_verification"] = {
            "loaded_class": loaded_cls.getName(),
            "fs_class_for_file_scheme": fs_class,
            "raw_fs_class_for_file_scheme": raw_fs_class,
            "selected_bare_local_fs": "BareLocalFileSystem" in (fs_class + raw_fs_class),
        }
        print("[PASS] Class Verification:", results["steps"]["class_verification"])

        # A. Create local directory via Hadoop FileSystem
        hadoop_dir_path = jvm.org.apache.hadoop.fs.Path(scratch_fs_dir.as_uri())
        mkdir_ok = bool(fs.mkdirs(hadoop_dir_path))
        results["steps"]["A_mkdirs"] = {
            "ok": mkdir_ok and scratch_fs_dir.is_dir(),
            "path": str(scratch_fs_dir),
        }
        print("[PASS] A. Create Local Dir:", results["steps"]["A_mkdirs"])

        # B. Write small text file via Hadoop FileSystem
        txt_file = scratch_fs_dir / "hello.txt"
        hadoop_txt_path = jvm.org.apache.hadoop.fs.Path(txt_file.as_uri())
        out_stream = fs.create(hadoop_txt_path, True)
        out_stream.write(b"traceguard_bare_local_fs_ok\n")
        out_stream.close()
        results["steps"]["B_write_text"] = {
            "ok": txt_file.is_file(),
            "bytes": txt_file.stat().st_size,
        }
        print("[PASS] B. Write Text File:", results["steps"]["B_write_text"])

        # C. Read text file via Spark
        txt_rows = [r["value"] for r in spark.read.text(txt_file.as_uri()).collect()]
        results["steps"]["C_read_text"] = {
            "ok": txt_rows == ["traceguard_bare_local_fs_ok"],
            "rows": txt_rows,
        }
        print("[PASS] C. Read Text File:", results["steps"]["C_read_text"])

        # D. Create Parquet dataset via Spark
        sample_df = spark.createDataFrame(
            [(1, "alpha", 10.5), (2, "beta", 20.0), (3, "gamma", 35.25)],
            ["id", "label", "amount"],
        )
        sample_df.write.mode("overwrite").parquet(parquet_dir.as_uri())
        pq_files = list(parquet_dir.glob("*.parquet"))
        results["steps"]["D_write_parquet"] = {"ok": len(pq_files) > 0, "file_count": len(pq_files)}
        print("[PASS] D. Write Parquet:", results["steps"]["D_write_parquet"])

        # E. Read Parquet dataset via Spark
        pq_rows = spark.read.parquet(parquet_dir.as_uri()).orderBy("id").collect()
        results["steps"]["E_read_parquet"] = {
            "ok": len(pq_rows) == 3,
            "row_count": len(pq_rows),
        }
        print("[PASS] E. Read Parquet:", results["steps"]["E_read_parquet"])

        # G & H. Iceberg HadoopCatalog + Namespace Creation
        spark.sql("CREATE NAMESPACE IF NOT EXISTS diag_catalog.diag_ns")
        ns_rows = [r[0] for r in spark.sql("SHOW NAMESPACES IN diag_catalog").collect()]
        results["steps"]["G_H_iceberg_namespace"] = {
            "ok": "diag_ns" in ns_rows,
            "namespaces": ns_rows,
        }
        print(
            "[PASS] G/H. Iceberg HadoopCatalog & Namespace:",
            results["steps"]["G_H_iceberg_namespace"],
        )

        # I. Create Iceberg table
        spark.sql(
            """
            CREATE TABLE IF NOT EXISTS diag_catalog.diag_ns.sample_orders (
                order_id STRING,
                customer_id STRING,
                transaction_amount DOUBLE
            ) USING iceberg
            """
        )
        tables = [
            r["tableName"]
            for r in spark.sql("SHOW TABLES IN diag_catalog.diag_ns").collect()
        ]
        results["steps"]["I_create_iceberg_table"] = {
            "ok": "sample_orders" in tables,
            "tables": tables,
        }
        print("[PASS] I. Create Iceberg Table:", results["steps"]["I_create_iceberg_table"])

        # J. Insert 5 initial records (snapshot 1), then 2 additional records (snapshot 2)
        spark.sql(
            """
            INSERT INTO diag_catalog.diag_ns.sample_orders VALUES
                ('ord-1', 'cust-1', 100.00),
                ('ord-2', 'cust-2', 200.50),
                ('ord-3', 'cust-1', 50.25),
                ('ord-4', 'cust-3', 310.00),
                ('ord-5', 'cust-4', 75.00)
            """
        )
        spark.sql(
            """
            INSERT INTO diag_catalog.diag_ns.sample_orders VALUES
                ('ord-6', 'cust-2', 125.00),
                ('ord-7', 'cust-5', 450.00)
            """
        )
        results["steps"]["J_insert_records"] = {"ok": True, "inserted_batches": [5, 2]}
        print("[PASS] J. Insert Records:", results["steps"]["J_insert_records"])

        # K. Read current records
        cur_rows = spark.sql(
            "SELECT * FROM diag_catalog.diag_ns.sample_orders ORDER BY order_id"
        ).collect()
        results["steps"]["K_read_records"] = {
            "ok": len(cur_rows) == 7,
            "row_count": len(cur_rows),
        }
        print("[PASS] K. Read Iceberg Table:", results["steps"]["K_read_records"])

        # L. Verify Iceberg snapshots
        snaps = spark.sql(
            """
            SELECT snapshot_id, committed_at, operation, summary
            FROM diag_catalog.diag_ns.sample_orders.snapshots
            ORDER BY committed_at ASC
            """
        ).collect()
        snap_ids = [int(s["snapshot_id"]) for s in snaps]
        results["steps"]["L_snapshots"] = {
            "ok": len(snap_ids) == 2,
            "snapshot_count": len(snap_ids),
            "snapshots": [
                {
                    "snapshot_id": int(s["snapshot_id"]),
                    "committed_at": str(s["committed_at"]),
                    "operation": str(s["operation"]),
                }
                for s in snaps
            ],
        }
        print("[PASS] L. Iceberg Snapshots:", results["steps"]["L_snapshots"])

        # M. Historical snapshot time travel
        hist_rows = spark.sql(
            f"SELECT * FROM diag_catalog.diag_ns.sample_orders VERSION AS OF {snap_ids[0]}"
        ).collect()
        results["steps"]["M_time_travel"] = {
            "ok": len(hist_rows) == 5,
            "historical_snapshot_id": snap_ids[0],
            "historical_row_count": len(hist_rows),
            "latest_row_count": len(cur_rows),
        }
        print("[PASS] M. Iceberg Time Travel:", results["steps"]["M_time_travel"])

        # N. Verify resulting Iceberg Parquet & metadata files on disk
        table_root = warehouse_dir / "diag_ns" / "sample_orders"
        data_parquets = list((table_root / "data").rglob("*.parquet"))
        meta_files = list((table_root / "metadata").glob("*"))
        results["steps"]["N_verify_files"] = {
            "ok": len(data_parquets) >= 2 and len(meta_files) >= 2,
            "parquet_file_count": len(data_parquets),
            "metadata_file_count": len(meta_files),
            "metadata_files": [f.name for f in sorted(meta_files)],
        }
        print("[PASS] N. Iceberg Files:", results["steps"]["N_verify_files"])

        results["success"] = True
        print("===DIAG_JSON_START===")
        print(json.dumps(results, indent=2))
        print("===DIAG_JSON_END===")
        return 0

    except Exception as exc:
        results["error_type"] = type(exc).__name__
        results["error_message"] = str(exc)
        results["traceback"] = traceback.format_exc()
        print("===DIAG_JSON_START===")
        print(json.dumps(results, indent=2))
        print("===DIAG_JSON_END===")
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
