"""Bronze Ingestion: Loads raw CSV trips and Parquet dimensions from dept-source to Bronze Delta tables."""
from __future__ import annotations
import argparse
import sys
import time
from pyspark.sql import functions as F
from spark_session import get_spark_session



def ingest_trips(spark, source_bucket: str, target_bucket: str, months: list[str]):
    target_path = f"{target_bucket}/raw_trips"
    print(f"\n[INFO] Starting trips ingestion for {len(months)} months...")

    for month in months:
        t0 = time.time()
        source_path = f"{source_bucket}/trips/year_month={month}/*.csv"

        # 1. Read raw CSV
        df = spark.read.option("header", "true").csv(source_path)

        # 2. Add audit metadata
        df_bronze = (
            df.withColumn("_source_file", F.input_file_name())
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("year_month", F.lit(month))
        )

        # 3. Write to Delta (automatic Parquet conversion + schema evolution)
        (
            df_bronze.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .partitionBy("year_month")
            .save(target_path)
        )

        duration = time.time() - t0
        print(f"  -> Ingested month {month} into Bronze ({duration:.1f}s)")


def ingest_dimensions(spark, source_bucket: str, target_bucket: str):
    """Ingests riders and driver monthly snapshots into Bronze."""
    print("\n[INFO] Ingesting dimension tables (Riders & Drivers)...")

    # 1. Riders
    riders_df = spark.read.parquet(f"{source_bucket}/riders/riders.parquet")
    (
        riders_df.withColumn("_ingested_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(f"{target_bucket}/raw_riders")
    )
    print("  -> Ingested raw_riders")

    # 2. Driver snapshots
    drivers_df = spark.read.parquet(f"{source_bucket}/drivers/drivers_snapshot_*.parquet")
    (
        drivers_df.withColumn("_source_file", F.input_file_name())
        .withColumn("_snapshot", F.regexp_extract(F.input_file_name(), r"drivers_snapshot_(.+)\.parquet", 1))
        .withColumn("_ingested_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(f"{target_bucket}/raw_driver_snapshots")
    )
    print("  -> Ingested raw_driver_snapshots")

    #3. Taxi zone lookup (Reference CSV - The only files is written as CSV)
    zones_df = spark.read.option("header", "true").csv(f"{source_bucket}/reference/taxi_zone_lookup.csv")
    (
        zones_df.withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(f"{target_bucket}/raw_taxi_zones")
    )
    print("   -> Ingested raw_taxi_zones")


def main():
    parser = argparse.ArgumentParser(description="Raw to Bronze Ingestion")
    parser.add_argument("--source", default="s3a://dept-source-test", help="Source bucket URI")
    parser.add_argument("--target", default="s3a://bronze-test", help="Bronze bucket URI")
    parser.add_argument("--months", default="2024-11,2024-12,2025-01,2025-02,2025-08", help="Comma-separated months")
    parser.add_argument("--only", default="all", choices=["all", "dimensions", "trips"], help="Subset of tables to ingest")
    args = parser.parse_args()

    months = [m.strip() for m in args.months.split(",") if m.strip()]

    spark = get_spark_session("Raw_to_Bronze_Ingestion")

    # Run ingestions
    if args.only in ("all", "dimensions"):
        ingest_dimensions(spark, args.source, args.target)
    if args.only in ("all", "trips"):
        ingest_trips(spark, args.source, args.target, months)

    print("\n[SUCCESS] Bronze Ingestion completed successfully!")
    spark.stop()


if __name__ == "__main__":
    main()