"""DP2: Bronze -> Silver transformation pipeline.

Reads raw Delta tables from Bronze and produces clean, deduplicated,
contract-enforced Silver Delta tables:
  - silver_trips         (schema-unified across v1/v2/v3, deduplicated, validated)
  - silver_riders        (deduplicated rider dimension)
  - silver_drivers_scd2  (SCD Type 2 history built from monthly driver snapshots)
"""
from __future__ import annotations
import argparse
import json
import os
import time
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark_session import get_spark_session

# Tracked attributes that trigger a new SCD Type 2 version when changed
DRIVER_TRACKED_COLS = ["hvfhs_license_num", "vehicle_type", "driver_tier"]
DEFAULT_CONTRACTS_PATH = os.path.join(os.path.dirname(__file__), "silver_contracts.json")


def load_contracts(path: str = DEFAULT_CONTRACTS_PATH) -> dict:
    """Loads the declarative Silver schema contracts from JSON."""
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def apply_schema_contract(df: DataFrame, contract: dict, dataset_name: str) -> DataFrame:
    """Enforces a declarative schema contract on any Bronze DataFrame.

    Handles column renames (aliases), newly added/dropped columns, explicit
    type casting, unexpected drift alerts, and deterministic column projection.
    """
    existing_cols = set(df.columns)

    # Identify all known canonical and alias column names to spot unmapped drift
    known_cols = set(contract.keys())
    for spec in contract.values():
        known_cols.update(spec.get("aliases", []))

    unexpected = sorted(existing_cols - known_cols)
    if unexpected:
        print(f"  [WARN] [{dataset_name}] Unexpected columns ignored by contract: {unexpected}")

    # Build one Column projection per target field in the contract
    projections = []
    for target_col, spec in contract.items():
        candidates = [c for c in [target_col] + spec.get("aliases", []) if c in existing_cols]
        default_val = spec.get("default")

        if len(candidates) > 1:
            expr = F.coalesce(*[F.col(c) for c in candidates])
        elif len(candidates) == 1:
            expr = F.col(candidates[0])
        else:
            expr = F.lit(default_val)

        if default_val is not None:
            expr = F.coalesce(expr, F.lit(default_val))

        projections.append(expr.cast(spec["type"]).alias(target_col))

    return df.select(*projections).withColumn("_silver_processed_at", F.current_timestamp())


def deduplicate_by_key(df: DataFrame, key_col: str, order_cols: list[F.Column]) -> DataFrame:
    """Deduplicates a DataFrame deterministically, keeping the top row per key_col."""
    w = Window.partitionBy(key_col).orderBy(*order_cols)
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def filter_valid_trips(df: DataFrame) -> DataFrame:
    """Enforces Silver quality gates: non-null join keys, valid physics, and DST-safe ordering.

    Normally requires dropoff_datetime >= pickup_datetime (including March Spring Forward).
    Permits dropoff < pickup ONLY during the exact US Fall Back DST window
    (1st Sunday of November, 01:00-01:59) when adding 3600s matches trip_time.
    """
    is_nov_fall_back_sunday = (
        (F.month("pickup_datetime") == 11)
        & (F.dayofweek("pickup_datetime") == 1)  # Spark dayofweek: 1 = Sunday
        & (F.dayofmonth("pickup_datetime") <= 7)
        & (F.hour("pickup_datetime") == 1)
        & (F.hour("dropoff_datetime") == 1)
    )
    wall_diff_s = F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")
    valid_fall_back = is_nov_fall_back_sunday & (
        F.abs((wall_diff_s + 3600) - F.col("trip_time")) <= 5
    )

    return df.filter(
        F.col("trip_id").isNotNull()
        & F.col("rider_id").isNotNull()
        & F.col("driver_id").isNotNull()
        & F.col("pickup_datetime").isNotNull()
        & (F.col("trip_miles") >= 0)
        & (F.col("trip_time") >= 0)
        & ((F.col("dropoff_datetime") >= F.col("pickup_datetime")) | valid_fall_back)
    )


def build_driver_scd2(df: DataFrame) -> DataFrame:
    """Collapses unchanged driver snapshots and builds SCD Type 2 validity intervals.

    Produces effective_from, effective_to, and is_current columns by hashing
    DRIVER_TRACKED_COLS and comparing consecutive snapshots with LAG/LEAD.
    """
    with_hash = df.filter(F.col("driver_id").isNotNull()).withColumn(
        "_attr_hash",
        F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c), F.lit("")) for c in DRIVER_TRACKED_COLS]), 256),
    )

    w_ordered = Window.partitionBy("driver_id").orderBy(F.col("updated_at").asc(), F.col("_snapshot").asc())
    changes_only = (
        with_hash.withColumn("_prev_hash", F.lag("_attr_hash").over(w_ordered))
        .filter(F.col("_prev_hash").isNull() | (F.col("_attr_hash") != F.col("_prev_hash")))
        .drop("_attr_hash", "_prev_hash")
    )

    w_scd = Window.partitionBy("driver_id").orderBy(F.col("updated_at").asc())
    return (
        changes_only.withColumn("effective_from", F.col("updated_at"))
        .withColumn("_next_effective_from", F.lead("updated_at").over(w_scd))
        .withColumn("is_current", F.col("_next_effective_from").isNull())
        .withColumn(
            "effective_to",
            F.coalesce(F.col("_next_effective_from"), F.to_timestamp(F.lit("9999-12-31 23:59:59"))),
        )
        .drop("_next_effective_from")
    )


def transform_trips(
    spark: SparkSession,
    bronze_uri: str,
    silver_uri: str,
    contract: dict,
    months: list[str] | None = None,
) -> None:
    """Cleans, deduplicates, and writes raw_trips -> silver_trips month by month.

    Processing one month partition at a time keeps memory usage bounded and
    guarantees idempotent partition overwrites via Delta replaceWhere.
    """
    raw_df = spark.read.format("delta").load(f"{bronze_uri}/raw_trips")
    silver_path = f"{silver_uri}/silver_trips"

    if not months:
        months = sorted(r["year_month"] for r in raw_df.select("year_month").distinct().collect())

    print(f"\n[INFO] Transforming trips for {len(months)} month(s): {months}")

    for month in months:
        t0 = time.time()
        month_raw = raw_df.filter(F.col("year_month") == month)
        raw_count = month_raw.count()

        month_unified = apply_schema_contract(month_raw, contract, f"trips:{month}")
        month_deduped = deduplicate_by_key(month_unified, "trip_id", [F.col("_ingested_at").desc()])
        month_silver = filter_valid_trips(month_deduped)

        (
            month_silver.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"year_month = '{month}'")
            .option("mergeSchema", "true")
            .partitionBy("year_month")
            .save(silver_path)
        )

        # Read back exact count from the written Parquet partition metadata (avoids double-sorting)
        silver_count = (
            spark.read.format("delta").load(silver_path).filter(F.col("year_month") == month).count()
        )
        dropped = raw_count - silver_count
        print(
            f"  -> [trips:{month}] raw={raw_count:,}, silver={silver_count:,}, "
            f"removed(dups/invalid)={dropped:,} ({time.time() - t0:.1f}s)"
        )


def transform_riders(spark: SparkSession, bronze_uri: str, silver_uri: str, contract: dict) -> None:
    """Applies schema contract and deduplicates raw_riders -> silver_riders."""
    t0 = time.time()
    print("\n[INFO] Transforming raw_riders -> silver_riders...")

    raw_riders = spark.read.format("delta").load(f"{bronze_uri}/raw_riders")
    raw_count = raw_riders.count()

    contracted = apply_schema_contract(raw_riders, contract, "riders")
    silver_riders = deduplicate_by_key(
        contracted.filter(F.col("rider_id").isNotNull()),
        "rider_id",
        [F.col("_ingested_at").desc()],
    )

    silver_path = f"{silver_uri}/silver_riders"
    (
        silver_riders.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(silver_path)
    )
    silver_count = spark.read.format("delta").load(silver_path).count()
    print(f"  -> [riders] raw={raw_count:,}, silver={silver_count:,} ({time.time() - t0:.1f}s)")


def transform_drivers_scd2(spark: SparkSession, bronze_uri: str, silver_uri: str, contract: dict) -> None:
    """Applies schema contract and builds SCD Type 2 history -> silver_drivers_scd2."""
    t0 = time.time()
    print("\n[INFO] Building SCD Type 2 dimension -> silver_drivers_scd2...")

    raw_drivers = spark.read.format("delta").load(f"{bronze_uri}/raw_driver_snapshots")
    raw_count = raw_drivers.count()

    contracted = apply_schema_contract(raw_drivers, contract, "drivers")
    silver_drivers = build_driver_scd2(contracted)

    silver_path = f"{silver_uri}/silver_drivers_scd2"
    (
        silver_drivers.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(silver_path)
    )
    silver_count = spark.read.format("delta").load(silver_path).count()
    print(f"  -> [drivers_scd2] snapshots={raw_count:,}, versions={silver_count:,} ({time.time() - t0:.1f}s)")

def transform_taxi_zones(spark: SparkSession, bronze_uri: str, silver_uri: str, contract: dict) -> None:
    """Applies schema contract and deduplicates raw_taxi_zones -> silver_taxi_zones."""
    t0 = time.time()
    print("\n[INFO] Transforming raw_taxi_zones -> silver_taxi_zones...")

    raw_zones = spark.read.format("delta").load(f"{bronze_uri}/raw_taxi_zones")
    raw_count = raw_zones.count()

    contracted = apply_schema_contract(raw_zones, contract, "taxi_zones")
    silver_zones = deduplicate_by_key(
        contracted.filter(F.col("zone_id").isNotNull()),
        "zone_id",
        [F.col("_ingested_at").desc()],
    )

    silver_path = f"{silver_uri}/silver_taxi_zones"
    (
        silver_zones.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(silver_path)
    )
    silver_count = spark.read.format("delta").load(silver_path).count()
    print(f"  -> [taxi_zones] raw={raw_count:,}, silver={silver_count:,} ({time.time() - t0:.1f}s)")

def parse_args() -> argparse.Namespace:
    """Parses CLI arguments for Bronze URI, Silver URI, contracts path, and months."""
    parser = argparse.ArgumentParser(description="DP2: Bronze to Silver Transformation")
    parser.add_argument("--bronze", default="s3a://bronze-test", help="Source Bronze bucket URI")
    parser.add_argument("--silver", default="s3a://silver-test", help="Target Silver bucket URI")
    parser.add_argument("--contracts", default=DEFAULT_CONTRACTS_PATH, help="Path to silver_contracts.json")
    parser.add_argument(
        "--months",
        default="all",
        help="Comma-separated months (e.g. 2024-11,2025-08) or 'all' to discover from Bronze",
    )
    parser.add_argument(
        "--only",
        default="all",
        choices=["all", "dimensions", "trips"],
        help="Subset of tables to transform ('dimensions' skips trips)",
    )
    return parser.parse_args()


def main() -> None:
    """Entrypoint: loads contracts, initializes Spark, and runs Silver transformations."""
    args = parse_args()
    months = None if args.months == "all" else [m.strip() for m in args.months.split(",") if m.strip()]
    contracts = load_contracts(args.contracts)

    spark = get_spark_session("DP2_Bronze_to_Silver")
    if args.only in ("all", "dimensions"):
        transform_riders(spark, args.bronze, args.silver, contracts["riders"])
        transform_drivers_scd2(spark, args.bronze, args.silver, contracts["drivers"])
        transform_taxi_zones(spark, args.bronze, args.silver, contracts["taxi_zones"])
    if args.only in ("all", "trips"):
        transform_trips(spark, args.bronze, args.silver, contracts["trips"], months)

    print("\n[SUCCESS] Bronze -> Silver transformation completed!")
    spark.stop()


if __name__ == "__main__":
    main()
