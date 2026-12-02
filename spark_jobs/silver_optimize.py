"""DP2 Storage Optimization: Compaction (OPTIMIZE) + Z-Ordering on silver_trips.

Benchmarks a selective point lookup and a full-partition aggregation BEFORE and AFTER
running Delta OPTIMIZE ... ZORDER BY (driver_id, PULocationID) on a target month.
"""
from __future__ import annotations
import argparse
import statistics
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_session import get_spark_session


def get_table_detail(spark: SparkSession, table_path: str) -> tuple[int, float]:
    """Returns (num_files, size_mb) across the Delta table via DESCRIBE DETAIL."""
    row = spark.sql(f"DESCRIBE DETAIL delta.`{table_path}`").first()
    return int(row["numFiles"]), round(row["sizeInBytes"] / (1024 ** 2), 2)


def pick_sample_keys(spark: SparkSession, table_path: str, month: str) -> tuple[str, int]:
    """Picks a typical mid-frequency driver_id and the busiest PULocationID for benchmarking."""
    month_df = spark.read.format("delta").load(table_path).filter(F.col("year_month") == month)
    driver_id = (
        month_df.groupBy("driver_id")
        .count()
        .orderBy(F.desc("count"))
        .limit(50)
        .collect()[-1]["driver_id"]
    )
    pu_zone = (
        month_df.groupBy("PULocationID")
        .count()
        .orderBy(F.desc("count"))
        .first()["PULocationID"]
    )
    return driver_id, int(pu_zone)


def benchmark_queries(
    spark: SparkSession,
    table_path: str,
    month: str,
    driver_id: str,
    pu_zone: int,
    runs: int = 3,
) -> dict[str, float]:
    """Measures median runtime (with 1 warmup run) for selective lookup vs full-month agg."""
    df = spark.read.format("delta").load(table_path).filter(F.col("year_month") == month)

    selective_q = df.filter(
        (F.col("driver_id") == driver_id) & (F.col("PULocationID") == pu_zone)
    ).agg(F.count("*").alias("trips"), F.round(F.sum("base_passenger_fare"), 2).alias("fare"))

    full_agg_q = df.agg(
        F.count("*").alias("trips"),
        F.round(F.sum("base_passenger_fare"), 2).alias("fare"),
    )

    results = {}
    for label, query in [("selective_lookup", selective_q), ("full_month_agg", full_agg_q)]:
        timings = []
        # Run 1 warmup + `runs` measured iterations
        for i in range(runs + 1):
            t0 = time.perf_counter()
            query.collect()
            elapsed = time.perf_counter() - t0
            if i > 0:
                timings.append(elapsed)
        results[label] = round(statistics.median(timings), 3)

    return results


def run_optimize(spark: SparkSession, table_path: str, month: str, zorder_cols: str) -> dict:
    """Runs Delta OPTIMIZE with ZORDER BY on the target month partition and returns metrics."""
    sql = f"OPTIMIZE delta.`{table_path}` WHERE year_month = '{month}' ZORDER BY ({zorder_cols})"
    print(f"\n[INFO] Executing: {sql}")
    t0 = time.perf_counter()
    row = spark.sql(sql).first()
    elapsed = round(time.perf_counter() - t0, 2)
    metrics = row["metrics"].asDict() if "metrics" in row.asDict() else row.asDict()
    metrics["optimize_seconds"] = elapsed
    return metrics


def parse_args() -> argparse.Namespace:
    """Parses CLI flags for Silver URI, target month, Z-order columns, and target file size."""
    parser = argparse.ArgumentParser(description="DP2: Delta OPTIMIZE + ZORDER BY Benchmark")
    parser.add_argument("--silver", default="s3a://silver-test", help="Silver bucket URI")
    parser.add_argument("--month", default="2024-11", help="Target year_month partition")
    parser.add_argument("--zorder", default="driver_id,PULocationID", help="Comma-separated Z-order columns")
    parser.add_argument("--target-mb", type=int, default=64, help="Target compacted Parquet file size in MB")
    parser.add_argument("--runs", type=int, default=3, help="Measured query runs for median timing")
    return parser.parse_args()


def main() -> None:
    """Runs Before -> OPTIMIZE ZORDER BY -> After benchmark and prints a summary report."""
    args = parse_args()
    extra_cfg = {
        "spark.databricks.delta.optimize.maxFileSize": str(args.target_mb * 1024 * 1024),
    }
    spark = get_spark_session("DP2_Silver_Storage_Optimize", extra_configs=extra_cfg)
    spark.sparkContext.setLogLevel("WARN")

    table_path = f"{args.silver}/silver_trips"
    driver_id, pu_zone = pick_sample_keys(spark, table_path, args.month)
    print(f"[INFO] Benchmark keys: month={args.month}, driver_id={driver_id}, PULocationID={pu_zone}")

    files_before, size_before = get_table_detail(spark, table_path)
    q_before = benchmark_queries(spark, table_path, args.month, driver_id, pu_zone, args.runs)

    opt_metrics = run_optimize(spark, table_path, args.month, args.zorder)
    print(f"[INFO] OPTIMIZE metrics: {opt_metrics}")

    files_after, size_after = get_table_detail(spark, table_path)
    q_after = benchmark_queries(spark, table_path, args.month, driver_id, pu_zone, args.runs)

    print("\n=== DELTA STORAGE OPTIMIZATION REPORT ===")
    print(f"| Metric | Before | After |")
    print(f"| :--- | :---: | :---: |")
    print(f"| Total table files (`silver_trips`) | {files_before} | {files_after} |")
    print(f"| Total table size (MB) | {size_before:.2f} | {size_after:.2f} |")
    print(f"| Selective lookup (`driver_id` + `PULocationID`) | {q_before['selective_lookup']:.3f}s | {q_after['selective_lookup']:.3f}s |")
    print(f"| Control full-month aggregation | {q_before['full_month_agg']:.3f}s | {q_after['full_month_agg']:.3f}s |")
    spark.stop()

if __name__ == "__main__":
    main()