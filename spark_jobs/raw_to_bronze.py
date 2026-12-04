"""Bronze Ingestion: Loads raw CSV trips and Parquet dimensions from dept-source to Bronze Delta tables."""
from __future__ import annotations
import argparse
import sys
import time
from pyspark.sql import functions as F
from spark_session import get_spark_session

def discover_months(spark, source_bucket: str) -> list[str]:
    """Discovers available year_month=YYYY-MM folders under source_bucket/trips."""
    trips_root = f"{source_bucket.rstrip('/')}/trips"
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(trips_root)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)
    path = jvm.org.apache.hadoop.fs.Path(trips_root)
    if not fs.exists(path):
        raise FileNotFoundError(f"Trips source directory not found: {trips_root}")

    months = []
    for status in fs.listStatus(path):
        name = status.getPath().getName()
        if status.isDirectory() and name.startswith("year_month="):
            months.append(name.split("=", 1)[1])
    months.sort()
    if not months:
        raise ValueError(f"No year_month=* partitions found under {trips_root}")
    return months


def ingest_trips(spark, source_bucket: str, target_bucket: str, months: list[str]):
    """Ingests monthly trip CSVs into Bronze raw_trips idempotently using replaceWhere."""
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

        # 3. Write to Delta idempotently (overwrite only this month partition + schema evolution)
        (
            df_bronze.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"year_month = '{month}'")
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
    """Entrypoint: parses CLI arguments and ingests dimensions and/or monthly trips into Bronze."""
    parser = argparse.ArgumentParser(description="Raw to Bronze Ingestion")
    parser.add_argument("--source", default="s3a://dept-source-test", help="Source bucket URI")
    parser.add_argument("--target", default="s3a://bronze-test", help="Bronze bucket URI")
    parser.add_argument("--months", default="2024-11,2024-12,2025-01,2025-02,2025-08", help="Comma-separated months or 'all'")
    parser.add_argument("--only", default="all", choices=["all", "dimensions", "trips"], help="Subset of tables to ingest")
    args = parser.parse_args()

    spark = get_spark_session("Raw_to_Bronze_Ingestion")

    if args.only in ("all", "dimensions"):
        ingest_dimensions(spark, args.source, args.target)
    if args.only in ("all", "trips"):
        if args.months.strip().lower() == "all":
            months = discover_months(spark, args.source)
        else:
            months = [m.strip() for m in args.months.split(",") if m.strip()]
        ingest_trips(spark, args.source, args.target, months)

    print("\n[SUCCESS] Bronze Ingestion completed successfully!")
    spark.stop()


if __name__ == "__main__":
    main()