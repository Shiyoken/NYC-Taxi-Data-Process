"""DP3 Validation Gate: Offline Feature Store integrity and Feast readiness checks.

Verifies feat_zone_daily_stats and feat_od_route_stats:
  1. Non-empty tables with required Feast columns (event_timestamp, created)
  2. Zero NULLs in entity keys and Feast timestamp columns
  3. Zero duplicate (entity_key, event_timestamp) rows
  4. Domain invariants: positive rolling counts, non-negative speeds/fares/waits,
     and 7-day rolling counts never exceed 30-day rolling counts
"""
from __future__ import annotations
import argparse
import sys
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_session import get_spark_session


def status_label(passed: bool) -> str:
    """Returns PASS or FAIL string for validation logs."""
    if passed:
        return "PASS"
    return "FAIL"


def check_feature_table(
    df: DataFrame,
    table_name: str,
    entity_col: str,
    numeric_non_neg_cols: list[str],
) -> bool:
    """Checks row count, key/timestamp nulls, uniqueness, and non-negative metrics."""
    print(f"\n=== Checking {table_name} ===")
    all_ok = True

    total_rows = df.count()
    non_empty = total_rows > 0
    print(f"  [{status_label(non_empty)}] row_count={total_rows:,}")
    if not non_empty:
        return False

    required_cols = [entity_col, "event_timestamp", "created"]
    for col_name in required_cols:
        null_cnt = df.filter(F.col(col_name).isNull()).count()
        ok = null_cnt == 0
        print(f"  [{status_label(ok)}] null {col_name}: {null_cnt}")
        if not ok:
            all_ok = False

    distinct_pairs = df.select(entity_col, "event_timestamp").distinct().count()
    dup_cnt = total_rows - distinct_pairs
    dup_ok = dup_cnt == 0
    print(f"  [{status_label(dup_ok)}] duplicate ({entity_col}, event_timestamp): {dup_cnt}")
    if not dup_ok:
        all_ok = False

    for col_name in numeric_non_neg_cols:
        bad_cnt = df.filter(F.col(col_name) < 0).count()
        ok = bad_cnt == 0
        print(f"  [{status_label(ok)}] negative {col_name}: {bad_cnt}")
        if not ok:
            all_ok = False

    return all_ok


def check_zone_window_consistency(zone_df: DataFrame) -> bool:
    """Verifies that 7-day rolling trip counts never exceed 30-day rolling trip counts."""
    bad_cnt = zone_df.filter(F.col("zone_trips_7d") > F.col("zone_trips_30d")).count()
    ok = bad_cnt == 0
    print(f"  [{status_label(ok)}] zone_trips_7d <= zone_trips_30d violations: {bad_cnt}")
    return ok


def parse_args() -> argparse.Namespace:
    """Parses CLI arguments for the feature store Delta URI."""
    parser = argparse.ArgumentParser(description="DP3: Offline Feature Store Validation")
    parser.add_argument("--features", default="s3a://gold-test", help="Bucket URI containing feat_* tables")
    return parser.parse_args()


def main() -> None:
    """Runs all DP3 validation checks and exits with code 1 if any check fails."""
    args = parse_args()
    spark = get_spark_session("DP3_Validate_Features")
    spark.sparkContext.setLogLevel("WARN")

    zone_df = spark.read.format("delta").load(f"{args.features}/feat_zone_daily_stats")
    od_df = spark.read.format("delta").load(f"{args.features}/feat_od_route_stats")

    zone_ok = check_feature_table(
        zone_df,
        "feat_zone_daily_stats",
        "zone_id",
        [
            "zone_trips_7d", "zone_avg_wait_sec_7d", "zone_avg_speed_mph_7d", "zone_avg_fare_7d",
            "zone_trips_30d", "zone_avg_wait_sec_30d", "zone_avg_speed_mph_30d", "zone_avg_fare_30d",
        ],
    )
    window_ok = check_zone_window_consistency(zone_df)

    od_ok = check_feature_table(
        od_df,
        "feat_od_route_stats",
        "od_pair_id",
        [
            "od_trips_30d", "od_avg_miles_30d", "od_avg_duration_sec_30d",
            "od_avg_fare_30d", "od_avg_speed_mph_30d",
        ],
    )

    all_passed = zone_ok and window_ok and od_ok
    if all_passed:
        print("\nFINAL RESULT: ALL DP3 CHECKS PASSED")
    else:
        print("\nFINAL RESULT: SOME DP3 CHECKS FAILED")

    spark.stop()
    if all_passed:
        sys.exit(0)
    else:
        sys.exit(1)


if __name__ == "__main__":
    main()
