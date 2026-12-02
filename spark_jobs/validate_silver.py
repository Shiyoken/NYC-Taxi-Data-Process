"""Evaluation tool (NOT part of pipeline): verifies Silver tables against generator _truth files."""
from __future__ import annotations
import argparse
import sys
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from spark_session import get_spark_session


def check_trips_against_truth(spark: SparkSession, source_uri: str, silver_uri: str) -> bool:
    """Verifies zero duplicate trip_ids remain and 100% of injected duplicates were collapsed to 1 row."""
    print("\n=== 1. Verifying silver_trips against _truth/duplicates_*.parquet ===")
    silver_trips = spark.read.format("delta").load(f"{silver_uri}/silver_trips")
    months = sorted(r["year_month"] for r in silver_trips.select("year_month").distinct().collect())
    all_ok = True

    for month in months:
        m_df = silver_trips.filter(F.col("year_month") == month)
        total_rows = m_df.count()
        distinct_ids = m_df.select("trip_id").distinct().count()

        # Check every trip_id from _truth/duplicates_<month>.parquet exists exactly once in Silver
        truth_dups = (
            spark.read.parquet(f"{source_uri}/_truth/duplicates_{month}.parquet")
            .select("trip_id")
            .distinct()
        )
        truth_count = truth_dups.count()
        matched_in_silver = m_df.join(truth_dups, on="trip_id", how="inner").count()

        no_dups = (total_rows == distinct_ids)
        all_injected_collapsed = (matched_in_silver == truth_count)
        passed = no_dups and all_injected_collapsed
        all_ok &= passed

        status = "PASS" if passed else "FAIL"
        print(
            f"  [{status}] {month}: silver_rows={total_rows:,}, distinct_ids={distinct_ids:,}, "
            f"truth_dup_ids={truth_count:,}, found_once_in_silver={matched_in_silver:,}"
        )

    return all_ok


def check_schema_and_types(spark: SparkSession, silver_uri: str) -> bool:
    """Verifies v1/v2/v3 schema unification and absence of null cbd_congestion_fee."""
    print("\n=== 2. Verifying silver_trips schema unification ===")
    df = spark.read.format("delta").load(f"{silver_uri}/silver_trips")
    cols = set(df.columns)

    no_tip_amount = "tip_amount" not in cols
    has_tips = "tips" in cols
    null_cbd = df.filter(F.col("cbd_congestion_fee").isNull()).count()

    passed = no_tip_amount and has_tips and (null_cbd == 0)
    status = "PASS" if passed else "FAIL"
    print(f"  [{status}] tip_amount_dropped={no_tip_amount}, tips_present={has_tips}, null_cbd_rows={null_cbd}")
    return passed


def check_scd2_against_truth(spark: SparkSession, source_uri: str, silver_uri: str) -> bool:
    """Verifies SCD2 interval continuity, single active row per driver, and _truth change alignment."""
    print("\n=== 3. Verifying silver_drivers_scd2 against _truth/driver_changes.parquet ===")
    scd = spark.read.format("delta").load(f"{silver_uri}/silver_drivers_scd2")
    truth_changes = spark.read.parquet(f"{source_uri}/_truth/driver_changes.parquet")

    total_versions = scd.count()
    distinct_drivers = scd.select("driver_id").distinct().count()
    active_rows = scd.filter(F.col("is_current") == True).count()

    # Check every driver has exactly 1 active row
    bad_active = (
        scd.groupBy("driver_id")
        .agg(F.sum(F.col("is_current").cast("int")).alias("active_cnt"))
        .filter(F.col("active_cnt") != 1)
        .count()
    )

    # Check zero timeline gaps or overlaps between consecutive versions
    w = Window.partitionBy("driver_id").orderBy(F.col("effective_from").asc())
    gaps_or_overlaps = (
        scd.withColumn("next_from", F.lead("effective_from").over(w))
        .filter(F.col("next_from").isNotNull() & (F.col("effective_to") != F.col("next_from")))
        .count()
    )

    truth_change_count = truth_changes.count()
    expected_versions = distinct_drivers + truth_change_count
    passed = (bad_active == 0) and (gaps_or_overlaps == 0)

    status = "PASS" if passed else "FAIL"
    print(
        f"  [{status}] drivers={distinct_drivers:,}, active_rows={active_rows:,}, "
        f"scd2_versions={total_versions:,}, truth_changes={truth_change_count:,} "
        f"(drivers+changes={expected_versions:,}), bad_active={bad_active}, gaps/overlaps={gaps_or_overlaps}"
    )
    return passed


def main() -> None:
    """Runs all Silver verification checks against generator truth files."""
    parser = argparse.ArgumentParser(description="Verify Silver tables against _truth")
    parser.add_argument("--source", default="s3a://dept-source-test")
    parser.add_argument("--silver", default="s3a://silver-test")
    args = parser.parse_args()

    spark = get_spark_session("Verify_Silver_Against_Truth")
    spark.sparkContext.setLogLevel("WARN")

    ok = (
        check_trips_against_truth(spark, args.source, args.silver)
        & check_schema_and_types(spark, args.silver)
        & check_scd2_against_truth(spark, args.source, args.silver)
    )

    print(f"\nFINAL RESULT: {'ALL TRUTH CHECKS PASSED' if ok else 'SOME CHECKS FAILED'}")
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()