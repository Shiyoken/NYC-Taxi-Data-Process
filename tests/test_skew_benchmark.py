"""Unit tests for spark_jobs/skew_benchmark.py.

Verifies all 4 join strategies (baseline, aqe, salting, broadcast) produce
identical aggregation totals on synthetic skewed trip/rider data.
"""
from __future__ import annotations
import sys

sys.path.insert(0, "/opt/spark-apps")

from pyspark.sql import SparkSession

from skew_benchmark import aggregate_rider_revenue, build_strategy_configs, join_trips_and_riders


def make_local_spark() -> SparkSession:
    """Creates a local-mode SparkSession for isolated skew-strategy tests."""
    return (
        SparkSession.builder.master("local[2]")
        .appName("Test_Skew_Benchmark")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def test_all_four_strategies_match(spark: SparkSession) -> None:
    """Verifies baseline, aqe, salting, and broadcast yield identical totals on skewed data."""
    riders = spark.createDataFrame(
        [
            ("R_HOT", "business", "gold"),
            ("R_2", "personal", "none"),
            ("R_3", "personal", "plus"),
        ],
        ["rider_id", "account_type", "membership_tier"],
    )

    # Skewed trips: R_HOT has 50x more rows than normal riders, plus a null tip
    trips_data = [("R_HOT", 20.0, 2.0, 3.5)] * 50 + [
        ("R_2", 15.0, None, 2.0),
        ("R_3", 30.0, 5.0, 6.0),
    ]
    trips = spark.createDataFrame(trips_data, ["rider_id", "base_passenger_fare", "tips", "trip_miles"])

    results = {}
    for strat in ["baseline", "aqe", "salting", "broadcast"]:
        cfg = build_strategy_configs(strat)
        assert isinstance(cfg, dict) and len(cfg) > 0
        joined = join_trips_and_riders(trips, riders, strat, salt_factor=4)
        rows = [r.asDict() for r in aggregate_rider_revenue(joined).collect()]
        results[strat] = rows

    expected = results["baseline"]
    assert len(expected) == 3
    for strat in ["aqe", "salting", "broadcast"]:
        assert results[strat] == expected, f"Mismatch for {strat}: {results[strat]} != {expected}"

    print("[PASS] test_all_four_strategies_match (baseline == aqe == salting == broadcast)")


def main() -> None:
    spark = make_local_spark()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        test_all_four_strategies_match(spark)
        print("\nALL SKEW BENCHMARK TESTS PASSED!")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
