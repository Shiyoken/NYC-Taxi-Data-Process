"""DP2: 4-way Join Skew Benchmark (Baseline vs. AQE vs. Salting vs. Broadcast).

Joins skewed silver_trips with silver_riders on rider_id for a target month
and aggregates revenue/miles by rider account_type and membership_tier.
"""
from __future__ import annotations
import argparse
import time
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_session import get_spark_session


def build_strategy_configs(strategy: str) -> dict[str, str]:
    """Returns strategy-specific Spark configs to isolate each join technique fairly."""
    base = {"spark.sql.shuffle.partitions": "32"}

    if strategy == "baseline":
        # Disable AQE & auto-broadcast to expose raw Sort-Merge Join skew
        return {
            **base,
            "spark.sql.adaptive.enabled": "false",
            "spark.sql.autoBroadcastJoinThreshold": "-1",
        }
    if strategy == "aqe":
        # Force Shuffle Sort-Merge Join with AQE skew-splitting tuned for a 1-month slice
        return {
            **base,
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "16m",
            "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2",
            "spark.sql.adaptive.advisoryPartitionSizeInBytes": "16m",
            "spark.sql.autoBroadcastJoinThreshold": "-1",
        }
    if strategy == "salting":
        # Disable AQE & broadcast so speedup comes purely from manual key salting
        return {
            **base,
            "spark.sql.adaptive.enabled": "false",
            "spark.sql.autoBroadcastJoinThreshold": "-1",
        }
    if strategy == "broadcast":
        # Broadcast Hash Join eliminates the 20M-row trip shuffle completely
        return {
            **base,
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.autoBroadcastJoinThreshold": "104857600",  # 100 MB
        }
    raise ValueError(f"Unknown strategy: {strategy}")


def join_trips_and_riders(
    trips: DataFrame,
    riders: DataFrame,
    strategy: str,
    salt_factor: int = 8,
) -> DataFrame:
    """Executes the skewed rider_id join using the selected optimization strategy."""
    if strategy in ("baseline", "aqe"):
        return trips.join(riders, on="rider_id", how="inner")

    if strategy == "salting":
        # Spread hot rider_ids across salt_factor buckets; explode riders to match every bucket
        salted_trips = trips.withColumn("_salt", (F.rand(seed=42) * salt_factor).cast("int"))
        salted_riders = riders.withColumn(
            "_salt", F.explode(F.array([F.lit(i) for i in range(salt_factor)]))
        )
        return salted_trips.join(salted_riders, on=["rider_id", "_salt"], how="inner").drop("_salt")

    if strategy == "broadcast":
        return trips.join(F.broadcast(riders), on="rider_id", how="inner")

    raise ValueError(f"Unknown strategy: {strategy}")


def aggregate_rider_revenue(joined: DataFrame) -> DataFrame:
    """Aggregates trip count, fares, tips, and miles by rider account_type and membership_tier."""
    return (
        joined.groupBy("account_type", "membership_tier")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("base_passenger_fare"), 2).alias("total_fare"),
            F.round(F.sum(F.coalesce(F.col("tips"), F.lit(0.0))), 2).alias("total_tips"),
            F.round(F.sum("trip_miles"), 2).alias("total_miles"),
        )
        .orderBy("account_type", "membership_tier")
    )


def run_benchmark(
    spark: SparkSession,
    silver_uri: str,
    month: str,
    strategy: str,
    salt_factor: int,
) -> None:
    """Loads pruned Silver columns, runs the joined aggregation, and prints timing + sanity totals."""
    t0 = time.time()

    # Column pruning keeps the benchmark focused on join skew rather than wide-row I/O
    trips = (
        spark.read.format("delta")
        .load(f"{silver_uri}/silver_trips")
        .filter(F.col("year_month") == month)
        .select("rider_id", "base_passenger_fare", "tips", "trip_miles")
    )
    riders = (
        spark.read.format("delta")
        .load(f"{silver_uri}/silver_riders")
        .select("rider_id", "account_type", "membership_tier")
    )

    joined = join_trips_and_riders(trips, riders, strategy, salt_factor)
    summary = aggregate_rider_revenue(joined).collect()

    elapsed = time.time() - t0
    print(f"\n=== BENCHMARK RESULT: strategy={strategy}, month={month}, elapsed={elapsed:.2f}s ===")
    for row in summary:
        print(
            f"  account={row['account_type']:<8} | tier={row['membership_tier']:<8} | "
            f"trips={row['trip_count']:>10,} | fare=${row['total_fare']:>14,.2f}"
        )


def parse_args() -> argparse.Namespace:
    """Parses CLI flags for strategy, Silver URI, target month, and salt factor."""
    parser = argparse.ArgumentParser(description="DP2: 4-Way Join Skew Benchmark")
    parser.add_argument("--strategy", required=True, choices=["baseline", "aqe", "salting", "broadcast"])
    parser.add_argument("--silver", default="s3a://silver-test")
    parser.add_argument("--month", default="2024-11")
    parser.add_argument("--salt-factor", type=int, default=8)
    return parser.parse_args()


def main() -> None:
    """Entrypoint: configures Spark for the chosen strategy and executes the benchmark."""
    args = parse_args()
    app_names = {
        "baseline": "SkewBench_1_baseline",
        "aqe": "SkewBench_2_aqe",
        "salting": "SkewBench_3_salting",
        "broadcast": "SkewBench_4_broadcast",
    }
    spark = get_spark_session(app_names[args.strategy], extra_configs=build_strategy_configs(args.strategy))
    spark.sparkContext.setLogLevel("WARN")
    try:
        run_benchmark(spark, args.silver, args.month, args.strategy, args.salt_factor)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
