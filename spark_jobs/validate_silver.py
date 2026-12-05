"""DP1 Validation Gate: Bronze -> Silver integrity, deduplication, and SCD2 checks.

By default runs in pipeline mode (reads only Bronze & Silver, never _truth):
  1. silver_trips        : unique trip_id, non-null keys, valid physics, distinct parity vs Bronze
  2. Schema unification  : tip_amount merged into tips, 0 null cbd_congestion_fee
  3. silver_drivers_scd2 : 1 active row per driver, 0 timeline gaps or overlaps
  4. silver_riders/zones : non-empty, unique and non-null primary keys

Pass --verify-truth --source <uri> for optional manual cross-checking against generator _truth/.
"""
from __future__ import annotations
import argparse
import sys
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from spark_session import get_spark_session, write_validation_report


def status_label(passed: bool) -> str:
    """Returns PASS or FAIL string for readable validation output."""
    if passed:
        return "PASS"
    return "FAIL"


def parse_csv_list(raw_value: str) -> list[str]:
    """Splits a comma-separated string into a clean list of non-empty items."""
    items = []
    for part in raw_value.split(","):
        cleaned = part.strip()
        if cleaned:
            items.append(cleaned)
    return items


def check_trips_pipeline(
    spark: SparkSession,
    bronze_uri: str,
    silver_uri: str,
    months: list[str] | None,
    checks: list[dict],
) -> bool:
    """Verifies unique trip_id, non-null keys, and distinct trip conservation vs Bronze."""
    print("\n=== 1. Checking silver_trips (Dedup & Row Conservation vs Bronze) ===")
    raw_trips = spark.read.format("delta").load(f"{bronze_uri}/raw_trips")
    silver_trips = spark.read.format("delta").load(f"{silver_uri}/silver_trips")

    if not months:
        months = sorted(r["year_month"] for r in silver_trips.select("year_month").distinct().collect())
    if not months:
        print("  [FAIL] No partitions found in silver_trips")
        return False

    all_ok = True
    dedup_ok = True
    total_silver_rows = 0
    for month in months:
        m_df = silver_trips.filter(F.col("year_month") == month)
        total_rows = m_df.count()
        total_silver_rows += total_rows
        distinct_ids = m_df.select("trip_id").distinct().count()
        bronze_distinct = raw_trips.filter(F.col("year_month") == month).select("trip_id").distinct().count()

        no_dups = (total_rows > 0) and (total_rows == distinct_ids)  # Checking deduplication works
        conserved = (total_rows <= bronze_distinct) and (total_rows >= int(bronze_distinct * 0.99))
        passed = no_dups and conserved
        if not passed:
            all_ok = False
            dedup_ok = False
        print(
            f"  [{status_label(passed)}] {month}: silver_rows={total_rows:,}, "
            f"distinct_ids={distinct_ids:,}, bronze_distinct_ids={bronze_distinct:,}"
        )

    checks.append(
        {
            "table": "silver.silver_trips",
            "platform": "delta-lake",
            "check_name": "unique_trip_id_and_row_conservation",
            "column": "trip_id",
            "passed": dedup_ok,
            "details": f"months={len(months)}, total_silver_rows={total_silver_rows:,}",
        }
    )

    scoped = silver_trips.filter(F.col("year_month").isin(months))
    null_keys = scoped.filter(
        F.col("trip_id").isNull()
        | F.col("rider_id").isNull()
        | F.col("driver_id").isNull()
        | F.col("pickup_datetime").isNull()
    ).count()

    bad_physics = scoped.filter((F.col("trip_miles") < 0) | (F.col("trip_time") < 0)).count()
    gates_ok = (null_keys == 0) and (bad_physics == 0)
    if not gates_ok:
        all_ok = False
    checks.append(
        {
            "table": "silver.silver_trips",
            "platform": "delta-lake",
            "check_name": "non_null_keys_and_valid_physics",
            "column": "pickup_datetime",
            "passed": gates_ok,
            "details": f"null_keys={null_keys}, negative_miles_or_time={bad_physics}",
        }
    )
    print(f"  [{status_label(gates_ok)}] null_keys={null_keys}, negative_miles_or_time={bad_physics}")
    return all_ok


def check_schema_and_types(spark: SparkSession, silver_uri: str, checks: list[dict]) -> bool:
    """Verifies v1/v2/v3 schema unification and absence of null cbd_congestion_fee."""
    print("\n=== 2. Checking silver_trips Schema Unification ===")
    df = spark.read.format("delta").load(f"{silver_uri}/silver_trips")
    cols = set(df.columns)

    no_tip_amount = "tip_amount" not in cols
    has_tips = "tips" in cols
    null_cbd = df.filter(F.col("cbd_congestion_fee").isNull()).count()

    passed = no_tip_amount and has_tips and (null_cbd == 0)
    checks.append(
        {
            "table": "silver.silver_trips",
            "platform": "delta-lake",
            "check_name": "schema_unification_v1_v2_v3",
            "column": "tips",
            "passed": passed,
            "details": f"tip_amount_dropped={no_tip_amount}, tips_present={has_tips}, null_cbd_rows={null_cbd}",
        }
    )
    print(
        f"  [{status_label(passed)}] tip_amount_dropped={no_tip_amount}, "
        f"tips_present={has_tips}, null_cbd_rows={null_cbd}"
    )
    return passed


def check_scd2_invariants(spark: SparkSession, silver_uri: str, checks: list[dict]) -> bool:
    """Verifies SCD2 interval continuity and single active row per driver."""
    print("\n=== 3. Checking silver_drivers_scd2 Invariants ===")
    scd = spark.read.format("delta").load(f"{silver_uri}/silver_drivers_scd2")

    total_versions = scd.count()
    distinct_drivers = scd.select("driver_id").distinct().count()
    active_rows = scd.filter(F.col("is_current") == True).count()

    bad_active = (
        scd.groupBy("driver_id")
        .agg(F.sum(F.col("is_current").cast("int")).alias("active_cnt"))
        .filter(F.col("active_cnt") != 1)
        .count()
    )
    # bad_active -> checking that each drive should have exactly 1 active row

    w = Window.partitionBy("driver_id").orderBy(F.col("effective_from").asc())
    gaps_or_overlaps = (
        scd.withColumn("next_from", F.lead("effective_from").over(w))
        .filter(F.col("next_from").isNotNull() & (F.col("effective_to") != F.col("next_from")))
        .count()
    )
    # gaps_or_overlaps: no gaps between the effective_to -> the next effective_from, should be "0" using window func

    passed = (total_versions > 0) and (bad_active == 0) and (gaps_or_overlaps == 0)
    checks.append(
        {
            "table": "silver.silver_drivers_scd2",
            "platform": "delta-lake",
            "check_name": "scd2_single_active_and_continuous_timeline",
            "column": "is_current",
            "passed": passed,
            "details": (
                f"drivers={distinct_drivers:,}, versions={total_versions:,}, "
                f"bad_active={bad_active}, gaps_or_overlaps={gaps_or_overlaps}"
            ),
        }
    )
    print(
        f"  [{status_label(passed)}] drivers={distinct_drivers:,}, active_rows={active_rows:,}, "
        f"scd2_versions={total_versions:,}, bad_active={bad_active}, gaps_or_overlaps={gaps_or_overlaps}"
    )
    return passed


def check_silver_dims(spark: SparkSession, silver_uri: str, checks: list[dict]) -> bool:
    """Verifies silver_riders and silver_taxi_zones are non-empty with unique non-null keys."""
    print("\n=== 4. Checking silver_riders & silver_taxi_zones ===")
    all_ok = True
    for table_name, key_col in [("silver_riders", "rider_id"), ("silver_taxi_zones", "zone_id")]:
        df = spark.read.format("delta").load(f"{silver_uri}/{table_name}")
        cnt = df.count()
        distinct_cnt = df.select(key_col).distinct().count()
        null_cnt = df.filter(F.col(key_col).isNull()).count()
        ok = (cnt > 0) and (cnt == distinct_cnt) and (null_cnt == 0)
        if not ok:
            all_ok = False
        checks.append(
            {
                "table": f"silver.{table_name}",
                "platform": "delta-lake",
                "check_name": "unique_non_null_primary_key",
                "column": key_col,
                "passed": ok,
                "details": f"rows={cnt:,}, distinct={distinct_cnt:,}, nulls={null_cnt}",
            }
        )
        print(f"  [{status_label(ok)}] {table_name}: rows={cnt:,}, distinct_{key_col}={distinct_cnt:,}, nulls={null_cnt}")
    return all_ok


def check_against_truth(
    spark: SparkSession,
    source_uri: str,
    silver_uri: str,
    months: list[str] | None,
) -> bool:
    """Optional audit: cross-checks Silver dedup & SCD2 against generator _truth files."""
    print("\n=== 5. Optional Audit Against _truth/ ===")
    silver_trips = spark.read.format("delta").load(f"{silver_uri}/silver_trips")
    if not months:
        months = sorted(r["year_month"] for r in silver_trips.select("year_month").distinct().collect())
    all_ok = True

    for month in months:
        m_df = silver_trips.filter(F.col("year_month") == month)
        truth_dups = spark.read.parquet(f"{source_uri}/_truth/duplicates_{month}.parquet").select("trip_id").distinct()
        truth_cnt = truth_dups.count()
        matched = m_df.join(truth_dups, on="trip_id", how="inner").count()
        ok = matched == truth_cnt
        if not ok:
            all_ok = False
        print(f"  [{status_label(ok)}] {month}: truth_dup_ids={truth_cnt:,}, collapsed_once={matched:,}")

    scd = spark.read.format("delta").load(f"{silver_uri}/silver_drivers_scd2")
    truth_changes = spark.read.parquet(f"{source_uri}/_truth/driver_changes.parquet").count()
    distinct_drivers = scd.select("driver_id").distinct().count()
    scd_cnt = scd.count()
    scd_ok = scd_cnt == (distinct_drivers + truth_changes)
    if not scd_ok:
        all_ok = False
    print(f"  [{status_label(scd_ok)}] scd2_versions={scd_cnt:,}, expected={distinct_drivers + truth_changes:,}")
    return all_ok


def main() -> None:
    """Runs Silver validation checks and exits with code 1 if any check fails."""
    parser = argparse.ArgumentParser(description="DP1: Validate Silver Layer")
    parser.add_argument("--bronze", default="s3a://bronze", help="Source Bronze bucket URI")
    parser.add_argument("--silver", default="s3a://silver", help="Target Silver bucket URI")
    parser.add_argument("--months", default="all", help="Comma-separated months or 'all'")
    parser.add_argument("--source", default="s3a://dept-source", help="Source URI (only used with --verify-truth)")
    parser.add_argument("--verify-truth", action="store_true", help="Also verify against generator _truth/ files")
    parser.add_argument("--report-path", default=None, help="Optional JSON output path for DataHub assertions")
    args = parser.parse_args()

    if args.months.strip().lower() == "all":
        months = None
    else:
        months = parse_csv_list(args.months)

    spark = get_spark_session("DP1_Validate_Silver")
    spark.sparkContext.setLogLevel("WARN")

    checks: list[dict] = []
    trips_ok = check_trips_pipeline(spark, args.bronze, args.silver, months, checks)
    schema_ok = check_schema_and_types(spark, args.silver, checks)
    scd_ok = check_scd2_invariants(spark, args.silver, checks)
    dims_ok = check_silver_dims(spark, args.silver, checks)

    all_passed = trips_ok and schema_ok and scd_ok and dims_ok
    if args.verify_truth:
        truth_ok = check_against_truth(spark, args.source, args.silver, months)
        all_passed = all_passed and truth_ok

    write_validation_report(args.report_path, "dp1_bronze_to_silver", checks, all_passed)
    if all_passed:
        print("\nFINAL RESULT: ALL SILVER CHECKS PASSED")
    else:
        print("\nFINAL RESULT: SOME CHECKS FAILED")

    spark.stop()
    if all_passed:
        sys.exit(0)
    else:
        sys.exit(1)


if __name__ == "__main__":
    main()
