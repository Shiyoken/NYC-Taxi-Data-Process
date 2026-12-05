"""DP1 Validation Gate: Source -> Bronze reconciliation and integrity checks.

Verifies Bronze Delta tables against the raw department export (never reads _truth):
  1. raw_trips            : per-month row count matches source CSVs, audit metadata non-null
  2. raw_riders           : row count matches source riders.parquet, non-null rider_id
  3. raw_driver_snapshots : row count matches source snapshots, non-null driver_id
  4. raw_taxi_zones       : row count matches taxi_zone_lookup.csv, non-null LocationID
"""
from __future__ import annotations
import argparse
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_session import get_spark_session, write_validation_report


def status_label(passed: bool) -> str:
    """Returns PASS or FAIL string for validation logs."""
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


def check_raw_trips(
    spark: SparkSession,
    source_uri: str,
    bronze_uri: str,
    months: list[str] | None,
    checks: list[dict],
) -> bool:
    """Reconciles raw_trips row counts per month against source CSVs and checks metadata."""
    print("\n=== 1. Checking raw_trips ===")
    raw_trips = spark.read.format("delta").load(f"{bronze_uri}/raw_trips")

    if not months:
        months = sorted(r["year_month"] for r in raw_trips.select("year_month").distinct().collect())

    if not months:
        print("  [FAIL] No year_month partitions found in raw_trips")
        return False

    bronze_counts = {}
    for row in raw_trips.filter(F.col("year_month").isin(months)).groupBy("year_month").count().collect():
        bronze_counts[row["year_month"]] = row["count"]

    all_ok = True
    month_summaries = []
    for month in months:
        src_cnt = spark.read.option("header", "true").csv(f"{source_uri}/trips/year_month={month}/*.csv").count()
        brz_cnt = bronze_counts.get(month, 0)
        ok = (src_cnt > 0) and (src_cnt == brz_cnt)
        if not ok:
            all_ok = False
        month_summaries.append(f"{month}:{brz_cnt:,}/{src_cnt:,}")
        print(f"  [{status_label(ok)}] {month}: source_csv={src_cnt:,}, bronze={brz_cnt:,}")

    checks.append(
        {
            "table": "bronze.raw_trips",
            "platform": "delta-lake",
            "check_name": "row_count_matches_source_csv",
            "column": "",
            "passed": all_ok,
            "details": ", ".join(month_summaries),
        }
    )

    scoped = raw_trips.filter(F.col("year_month").isin(months))
    null_meta = scoped.filter(
        F.col("_source_file").isNull() | F.col("_ingested_at").isNull() | F.col("trip_id").isNull()
    ).count()
    meta_ok = null_meta == 0
    if not meta_ok:
        all_ok = False
    checks.append(
        {
            "table": "bronze.raw_trips",
            "platform": "delta-lake",
            "check_name": "non_null_audit_and_trip_id",
            "column": "trip_id",
            "passed": meta_ok,
            "details": f"null_audit_or_trip_id={null_meta}",
        }
    )
    print(f"  [{status_label(meta_ok)}] null audit/key columns (_source_file, _ingested_at, trip_id): {null_meta}")

    return all_ok


def check_raw_dimensions(
    spark: SparkSession,
    source_uri: str,
    bronze_uri: str,
    checks: list[dict],
) -> bool:
    """Reconciles raw_riders, raw_driver_snapshots, and raw_taxi_zones against source files."""
    print("\n=== 2. Checking Bronze Dimensions ===")
    specs = [
        (
            "raw_riders",
            spark.read.parquet(f"{source_uri}/riders/riders.parquet"),
            "rider_id",
        ),
        (
            "raw_driver_snapshots",
            spark.read.parquet(f"{source_uri}/drivers/drivers_snapshot_*.parquet"),
            "driver_id",
        ),
        (
            "raw_taxi_zones",
            spark.read.option("header", "true").csv(f"{source_uri}/reference/taxi_zone_lookup.csv"),
            "LocationID",
        ),
    ]

    all_ok = True
    for table_name, src_df, key_col in specs:
        src_cnt = src_df.count()
        brz_df = spark.read.format("delta").load(f"{bronze_uri}/{table_name}")
        brz_cnt = brz_df.count()
        null_keys = brz_df.filter(F.col(key_col).isNull()).count()

        ok = (src_cnt > 0) and (src_cnt == brz_cnt) and (null_keys == 0)
        if not ok:
            all_ok = False
        checks.append(
            {
                "table": f"bronze.{table_name}",
                "platform": "delta-lake",
                "check_name": "row_count_and_key_not_null",
                "column": key_col,
                "passed": ok,
                "details": f"source={src_cnt:,}, bronze={brz_cnt:,}, null_{key_col}={null_keys}",
            }
        )
        print(
            f"  [{status_label(ok)}] {table_name}: source={src_cnt:,}, bronze={brz_cnt:,}, "
            f"null_{key_col}={null_keys}"
        )

    return all_ok


def parse_args() -> argparse.Namespace:
    """Parses CLI arguments for Source URI, Bronze URI, and target months."""
    parser = argparse.ArgumentParser(description="DP0: Validate Bronze Layer")
    parser.add_argument("--source", default="s3a://dept-source", help="Source bucket URI")
    parser.add_argument("--bronze", default="s3a://bronze", help="Bronze bucket URI")
    parser.add_argument("--months", default="all", help="Comma-separated months or 'all'")
    parser.add_argument("--report-path", default=None, help="Optional JSON output path for DataHub assertions")
    return parser.parse_args()


def main() -> None:
    """Runs all Bronze validation checks and exits with code 1 on any failure."""
    args = parse_args()
    if args.months.strip().lower() == "all":
        months = None
    else:
        months = parse_csv_list(args.months)

    spark = get_spark_session("DP0_Validate_Bronze")
    spark.sparkContext.setLogLevel("WARN")

    checks: list[dict] = []
    trips_ok = check_raw_trips(spark, args.source, args.bronze, months, checks)
    dims_ok = check_raw_dimensions(spark, args.source, args.bronze, checks)

    all_passed = trips_ok and dims_ok
    write_validation_report(args.report_path, "dp0_raw_to_bronze", checks, all_passed)
    if all_passed:
        print("\nFINAL RESULT: ALL BRONZE CHECKS PASSED")
    else:
        print("\nFINAL RESULT: SOME BRONZE CHECKS FAILED")

    spark.stop()
    if all_passed:
        sys.exit(0)
    else:
        sys.exit(1)


if __name__ == "__main__":
    main()
