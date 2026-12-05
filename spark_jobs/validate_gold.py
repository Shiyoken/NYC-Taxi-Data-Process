"""DP2 Validation Gate: Silver -> Gold integrity and reconciliation checks.

Verifies Gold Delta tables against Silver (never reads _truth):
  1. Row conservation  : fact_trips rows == silver_trips rows per month; obt_trips == fact_trips
  2. Primary key       : trip_id is unique in fact_trips
  3. Point-in-time FK  : zero orphan driver_sk rows
  4. Dimension FKs     : rider_id, company_key, date_key, pu_zone_id, do_zone_id all match dims
  5. SCD Type 2        : 1 active row per driver, unique driver_sk, zero gaps or overlaps
  6. Map-App columns   : pickup_hour in 0..23, no negative request_to_pickup_sec or avg_speed_mph
  7. Marts reconcile   : mart_daily_zone_revenue & mart_driver_monthly match fact_trips totals
"""
from __future__ import annotations
import argparse
import sys
from pyspark.sql import DataFrame, SparkSession, Window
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


def check_row_counts_and_uniqueness(
    silver_trips: DataFrame,
    fact_trips: DataFrame,
    obt_trips: DataFrame,
    months: list[str],
    checks: list[dict],
) -> tuple[bool, int]:
    """Verifies per-month row parity (Silver == Fact == OBT) and trip_id uniqueness."""
    print("\n=== 1. Checking Row Conservation & Primary Key Uniqueness ===")
    all_ok = True

    silver_rows = silver_trips.filter(F.col("year_month").isin(months)).groupBy("year_month").count().collect()
    fact_rows = fact_trips.filter(F.col("year_month").isin(months)).groupBy("year_month").count().collect()

    silver_counts = {}
    for row in silver_rows:
        silver_counts[row["year_month"]] = row["count"]

    fact_counts = {}
    for row in fact_rows:
        fact_counts[row["year_month"]] = row["count"]

    total_fact = 0
    for month in months:
        s_cnt = silver_counts.get(month, 0)
        f_cnt = fact_counts.get(month, 0)
        total_fact += f_cnt
        matched = (s_cnt > 0) and (s_cnt == f_cnt)
        if not matched:
            all_ok = False
        print(f"  [{status_label(matched)}] {month}: silver={s_cnt:,}, fact={f_cnt:,}")

    # Single distributed distinct count for trip_id uniqueness
    distinct_fact = fact_trips.filter(F.col("year_month").isin(months)).select("trip_id").distinct().count()
    pk_ok = (distinct_fact == total_fact)
    if not pk_ok:
        all_ok = False
    checks.append(
        {
            "table": "gold.fact_trips",
            "platform": "delta-lake",
            "check_name": "row_parity_and_unique_trip_id",
            "column": "trip_id",
            "passed": all_ok,
            "details": f"fact_rows={total_fact:,}, distinct_trip_ids={distinct_fact:,}",
        }
    )
    print(f"  [{status_label(pk_ok)}] trip_id uniqueness: fact_rows={total_fact:,}, distinct_trip_ids={distinct_fact:,}")

    obt_count = obt_trips.filter(F.col("year_month").isin(months)).count()
    obt_ok = (obt_count == total_fact)
    if not obt_ok:
        all_ok = False
    checks.append(
        {
            "table": "gold.obt_trips",
            "platform": "delta-lake",
            "check_name": "row_parity_with_fact_trips",
            "column": "",
            "passed": obt_ok,
            "details": f"fact={total_fact:,}, obt={obt_count:,}",
        }
    )
    print(f"  [{status_label(obt_ok)}] obt_trips parity: fact={total_fact:,}, obt={obt_count:,}")

    return all_ok, total_fact


def check_foreign_keys(
    spark: SparkSession,
    gold_uri: str,
    fact_trips: DataFrame,
    total_fact: int,
    checks: list[dict],
) -> bool:
    """Checks point-in-time driver_sk coverage and referential integrity across all 5 dims."""
    print("\n=== 2. Checking Dimension Foreign Keys ===")
    all_ok = True

    orphans = fact_trips.filter(F.col("driver_sk").isNull()).count()
    orphan_ok = (orphans == 0)
    if not orphan_ok:
        all_ok = False
    print(f"  [{status_label(orphan_ok)}] point-in-time driver_sk nulls: {orphans:,} of {total_fact:,}")

    fk_specs = [
        ("rider_id", "dim_rider", "rider_id"),
        ("company_key", "dim_company", "company_key"),
        ("date_key", "dim_date", "date_key"),
        ("pu_zone_id", "dim_zone", "zone_id"),
        ("do_zone_id", "dim_zone", "zone_id"),
    ]

    for fact_col, dim_table, dim_col in fk_specs:
        dim_keys = spark.read.format("delta").load(f"{gold_uri}/{dim_table}").select(
            F.col(dim_col).alias(fact_col)
        )
        missing = fact_trips.select(fact_col).distinct().join(dim_keys, fact_col, "left_anti").count()
        ok = (missing == 0)
        if not ok:
            all_ok = False
        print(f"  [{status_label(ok)}] FK {fact_col} -> {dim_table}.{dim_col}: missing={missing:,}")

    checks.append(
        {
            "table": "gold.fact_trips",
            "platform": "delta-lake",
            "check_name": "dimension_foreign_key_integrity",
            "column": "driver_sk",
            "passed": all_ok,
            "details": f"orphan_driver_sk={orphans:,}, all_dim_fks_valid={all_ok}",
        }
    )
    return all_ok


def check_dim_driver_scd2(spark: SparkSession, gold_uri: str, checks: list[dict]) -> bool:
    """Verifies SCD Type 2 invariants on dim_driver (1 active row, unique SK, no gaps/overlaps)."""
    print("\n=== 3. Checking dim_driver SCD Type 2 ===")
    dim_driver = spark.read.format("delta").load(f"{gold_uri}/dim_driver")

    total_rows = dim_driver.count()
    distinct_sk = dim_driver.select("driver_sk").distinct().count()
    sk_dups = total_rows - distinct_sk

    bad_active = (
        dim_driver.groupBy("driver_id")
        .agg(F.sum(F.col("is_current").cast("int")).alias("active_cnt"))
        .filter(F.col("active_cnt") != 1)
        .count()
    )

    w = Window.partitionBy("driver_id").orderBy(F.col("valid_from_ts").asc())
    gaps_or_overlaps = (
        dim_driver.withColumn("next_from", F.lead("valid_from_ts").over(w))
        .filter(F.col("next_from").isNotNull() & (F.col("valid_to_ts") != F.col("next_from")))
        .count()
    )

    ok = (sk_dups == 0) and (bad_active == 0) and (gaps_or_overlaps == 0)
    checks.append(
        {
            "table": "gold.dim_driver",
            "platform": "delta-lake",
            "check_name": "scd2_validity_and_unique_surrogate_key",
            "column": "driver_sk",
            "passed": ok,
            "details": f"versions={total_rows:,}, sk_dups={sk_dups}, bad_active={bad_active}, gaps={gaps_or_overlaps}",
        }
    )
    print(
        f"  [{status_label(ok)}] versions={total_rows:,}, sk_dups={sk_dups}, "
        f"bad_active={bad_active}, gaps_or_overlaps={gaps_or_overlaps}"
    )
    return ok


def check_map_app_columns(fact_trips: DataFrame, checks: list[dict]) -> bool:
    """Checks derived Map-App metrics (pickup_hour, request_to_pickup_sec, avg_speed_mph)."""
    print("\n=== 4. Checking Derived Map-App Columns ===")
    bad_hours = fact_trips.filter(
        (F.col("pickup_hour") < 0) | (F.col("pickup_hour") > 23) | F.col("pickup_hour").isNull()
    ).count()
    neg_wait = fact_trips.filter(F.col("request_to_pickup_sec") < 0).count()
    neg_speed = fact_trips.filter(F.col("avg_speed_mph") < 0).count()

    ok = (bad_hours == 0) and (neg_wait == 0) and (neg_speed == 0)
    checks.append(
        {
            "table": "gold.fact_trips",
            "platform": "delta-lake",
            "check_name": "valid_derived_trip_metrics",
            "column": "request_to_pickup_sec",
            "passed": ok,
            "details": f"bad_pickup_hour={bad_hours}, neg_wait={neg_wait}, neg_speed={neg_speed}",
        }
    )
    print(
        f"  [{status_label(ok)}] bad_pickup_hour={bad_hours}, "
        f"negative_req_to_pickup={neg_wait}, negative_speed_mph={neg_speed}"
    )
    return ok


def check_marts_reconciliation(
    spark: SparkSession,
    gold_uri: str,
    fact_all: DataFrame,
    checks: list[dict],
) -> bool:
    """Verifies mart_daily_zone_revenue and mart_driver_monthly reconcile with fact_trips."""
    print("\n=== 5. Checking BI Marts Reconciliation ===")
    fact_agg = fact_all.agg(
        F.count("*").alias("trips"),
        F.sum("base_passenger_fare").alias("fare"),
    ).first()
    fact_trips_cnt = fact_agg["trips"]
    fact_fare = float(fact_agg["fare"] or 0.0)

    daily = spark.read.format("delta").load(f"{gold_uri}/mart_daily_zone_revenue").agg(
        F.sum("trips").alias("trips"),
        F.sum("total_base_fare").alias("fare"),
    ).first()
    daily_trips = daily["trips"] or 0
    daily_fare = float(daily["fare"] or 0.0)

    drv = spark.read.format("delta").load(f"{gold_uri}/mart_driver_monthly").agg(
        F.sum("trips").alias("trips"),
    ).first()
    drv_trips = drv["trips"] or 0

    fare_diff = abs(daily_fare - fact_fare)
    daily_ok = (daily_trips == fact_trips_cnt) and (fare_diff <= 0.01 + 1e-6 * abs(fact_fare))
    drv_ok = (drv_trips == fact_trips_cnt)

    checks.append(
        {
            "table": "gold.mart_daily_zone_revenue",
            "platform": "delta-lake",
            "check_name": "reconciles_with_fact_trips",
            "column": "trips",
            "passed": daily_ok,
            "details": f"trips={daily_trips:,} vs expected={fact_trips_cnt:,}, fare_diff={fare_diff:.4f}",
        }
    )
    checks.append(
        {
            "table": "gold.mart_driver_monthly",
            "platform": "delta-lake",
            "check_name": "reconciles_with_fact_trips",
            "column": "trips",
            "passed": drv_ok,
            "details": f"trips={drv_trips:,} vs expected={fact_trips_cnt:,}",
        }
    )
    print(
        f"  [{status_label(daily_ok)}] mart_daily_zone_revenue: "
        f"trips={daily_trips:,} (expected {fact_trips_cnt:,}), fare_diff={fare_diff:.4f}"
    )
    print(
        f"  [{status_label(drv_ok)}] mart_driver_monthly: "
        f"trips={drv_trips:,} (expected {fact_trips_cnt:,})"
    )

    return daily_ok and drv_ok


def parse_args() -> argparse.Namespace:
    """Parses CLI arguments for Silver URI, Gold URI, and target months."""
    parser = argparse.ArgumentParser(description="DP2: Validate Gold Layer")
    parser.add_argument("--silver", default="s3a://silver", help="Source Silver bucket URI")
    parser.add_argument("--gold", default="s3a://gold", help="Target Gold bucket URI")
    parser.add_argument("--months", default="all", help="Comma-separated months in Gold or 'all'")
    parser.add_argument("--report-path", default=None, help="Optional JSON output path for DataHub assertions")
    return parser.parse_args()


def main() -> None:
    """Runs all Gold validation checks and exits with code 1 if any check fails."""
    args = parse_args()
    spark = get_spark_session("DP2_Validate_Gold")
    spark.sparkContext.setLogLevel("WARN")

    silver_trips = spark.read.format("delta").load(f"{args.silver}/silver_trips")
    fact_all = spark.read.format("delta").load(f"{args.gold}/fact_trips")
    obt_all = spark.read.format("delta").load(f"{args.gold}/obt_trips")

    if args.months == "all":
        month_rows = fact_all.select("year_month").distinct().collect()
        months = sorted(row["year_month"] for row in month_rows)
    else:
        months = parse_csv_list(args.months)

    fact_scoped = fact_all.filter(F.col("year_month").isin(months))

    checks: list[dict] = []
    row_ok, total_fact = check_row_counts_and_uniqueness(silver_trips, fact_all, obt_all, months, checks)
    fk_ok = check_foreign_keys(spark, args.gold, fact_scoped, total_fact, checks)
    scd_ok = check_dim_driver_scd2(spark, args.gold, checks)
    app_ok = check_map_app_columns(fact_scoped, checks)
    mart_ok = check_marts_reconciliation(spark, args.gold, fact_all, checks)

    all_passed = row_ok and fk_ok and scd_ok and app_ok and mart_ok
    write_validation_report(args.report_path, "dp2_silver_to_gold", checks, all_passed)
    if all_passed:
        print("\nFINAL RESULT: ALL GOLD CHECKS PASSED")
    else:
        print("\nFINAL RESULT: SOME GOLD CHECKS FAILED")

    spark.stop()
    if all_passed:
        sys.exit(0)
    else:
        sys.exit(1)


if __name__ == "__main__":
    main()
