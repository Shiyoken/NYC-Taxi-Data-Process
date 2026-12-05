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

from spark_session import get_spark_session, write_validation_report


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
    checks: list[dict],
) -> bool:
    """Checks row count, key/timestamp nulls, uniqueness, and non-negative metrics."""
    print(f"\n=== Checking {table_name} ===")
    all_ok = True

    total_rows = df.count()
    non_empty = total_rows > 0
    print(f"  [{status_label(non_empty)}] row_count={total_rows:,}")
    if not non_empty:
        checks.append(
            {
                "table": f"gold.{table_name}",
                "platform": "delta-lake",
                "check_name": "non_empty_feature_table",
                "column": "",
                "passed": False,
                "details": "row_count=0",
            }
        )
        return False

    required_cols = [entity_col, "event_timestamp", "created"]
    null_summary = []
    nulls_ok = True
    for col_name in required_cols:
        null_cnt = df.filter(F.col(col_name).isNull()).count()
        ok = null_cnt == 0
        null_summary.append(f"{col_name}={null_cnt}")
        print(f"  [{status_label(ok)}] null {col_name}: {null_cnt}")
        if not ok:
            all_ok = False
            nulls_ok = False

    checks.append(
        {
            "table": f"gold.{table_name}",
            "platform": "delta-lake",
            "check_name": "feast_keys_and_timestamps_not_null",
            "column": "event_timestamp",
            "passed": nulls_ok,
            "details": f"rows={total_rows:,}, nulls({', '.join(null_summary)})",
        }
    )

    distinct_pairs = df.select(entity_col, "event_timestamp").distinct().count()
    dup_cnt = total_rows - distinct_pairs
    dup_ok = dup_cnt == 0
    print(f"  [{status_label(dup_ok)}] duplicate ({entity_col}, event_timestamp): {dup_cnt}")
    checks.append(
        {
            "table": f"gold.{table_name}",
            "platform": "delta-lake",
            "check_name": "unique_entity_event_timestamp",
            "column": entity_col,
            "passed": dup_ok,
            "details": f"duplicate_pairs={dup_cnt}",
        }
    )
    if not dup_ok:
        all_ok = False

    neg_ok = True
    neg_summary = []
    for col_name in numeric_non_neg_cols:
        bad_cnt = df.filter(F.col(col_name) < 0).count()
        ok = bad_cnt == 0
        if not ok:
            neg_ok = False
            all_ok = False
            neg_summary.append(f"{col_name}={bad_cnt}")
        print(f"  [{status_label(ok)}] negative {col_name}: {bad_cnt}")

    checks.append(
        {
            "table": f"gold.{table_name}",
            "platform": "delta-lake",
            "check_name": "non_negative_feature_metrics",
            "column": "",
            "passed": neg_ok,
            "details": "all_non_negative" if neg_ok else ", ".join(neg_summary),
        }
    )
    return all_ok


def check_zone_window_consistency(zone_df: DataFrame, checks: list[dict]) -> bool:
    """Verifies that 7-day rolling trip counts never exceed 30-day rolling trip counts."""
    bad_cnt = zone_df.filter(F.col("zone_trips_7d") > F.col("zone_trips_30d")).count()
    ok = bad_cnt == 0
    checks.append(
        {
            "table": "gold.feat_zone_daily_stats",
            "platform": "delta-lake",
            "check_name": "rolling_7d_lte_30d_consistency",
            "column": "zone_trips_7d",
            "passed": ok,
            "details": f"violations={bad_cnt}",
        }
    )
    print(f"  [{status_label(ok)}] zone_trips_7d <= zone_trips_30d violations: {bad_cnt}")
    return ok


def parse_args() -> argparse.Namespace:
    """Parses CLI arguments for the feature store Delta URI."""
    parser = argparse.ArgumentParser(description="DP3: Offline Feature Store Validation")
    parser.add_argument("--features", default="s3a://gold", help="Bucket URI containing feat_* tables")
    parser.add_argument("--report-path", default=None, help="Optional JSON output path for DataHub assertions")
    return parser.parse_args()


def main() -> None:
    """Runs all DP3 validation checks and exits with code 1 if any check fails."""
    args = parse_args()
    spark = get_spark_session("DP3_Validate_Features")
    spark.sparkContext.setLogLevel("WARN")

    zone_df = spark.read.format("delta").load(f"{args.features}/feat_zone_daily_stats")
    od_df = spark.read.format("delta").load(f"{args.features}/feat_od_route_stats")

    checks: list[dict] = []
    zone_ok = check_feature_table(
        zone_df,
        "feat_zone_daily_stats",
        "zone_id",
        [
            "zone_trips_7d", "zone_avg_wait_sec_7d", "zone_avg_speed_mph_7d", "zone_avg_fare_7d",
            "zone_trips_30d", "zone_avg_wait_sec_30d", "zone_avg_speed_mph_30d", "zone_avg_fare_30d",
        ],
        checks,
    )
    window_ok = check_zone_window_consistency(zone_df, checks)

    od_ok = check_feature_table(
        od_df,
        "feat_od_route_stats",
        "od_pair_id",
        [
            "od_trips_30d", "od_avg_miles_30d", "od_avg_duration_sec_30d",
            "od_avg_fare_30d", "od_avg_speed_mph_30d",
        ],
        checks,
    )

    all_passed = zone_ok and window_ok and od_ok
    write_validation_report(args.report_path, "dp3_gold_to_features", checks, all_passed)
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
