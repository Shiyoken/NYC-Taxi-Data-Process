"""DP3: Offline Feature Store builder (Gold fact_trips -> feat_* Delta tables).

Builds Feast-compatible offline feature tables with entity keys, event_timestamp,
and created timestamps:
  - feat_zone_daily_stats : 7-day & 30-day rolling zone features (role-playing key: zone_id)
  - feat_od_route_stats   : 30-day rolling origin->destination route features (key: od_pair_id)
"""
from __future__ import annotations
import argparse
import time
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark_session import get_spark_session

SECONDS_PER_DAY = 86400


def parse_csv_list(raw_value: str) -> list[str]:
    """Splits a comma-separated string into a clean list of non-empty items."""
    items = []
    for part in raw_value.split(","):
        cleaned = part.strip()
        if cleaned:
            items.append(cleaned)
    return items


def write_overwrite(df: DataFrame, path: str) -> None:
    """Writes a feature table to Delta with full schema replacement."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )


def safe_divide(numerator: F.Column, denominator: F.Column, decimals: int) -> F.Column:
    """Divides numerator by denominator rounded to decimals, returning NULL when denominator <= 0."""
    return F.when(denominator > 0, F.round(numerator / denominator, decimals)).otherwise(
        F.lit(None).cast("double")
    )


def add_feast_timestamps(df: DataFrame, date_col: str) -> DataFrame:
    """Adds Feast-required event_timestamp (end of day) and created timestamp columns."""
    end_of_day_str = F.concat(F.col(date_col).cast("string"), F.lit(" 23:59:59"))
    return (
        df.withColumn("event_timestamp", F.to_timestamp(end_of_day_str, "yyyy-MM-dd HH:mm:ss"))
        .withColumn("created", F.current_timestamp())
    )


def build_feat_zone_daily_stats(fact_trips: DataFrame) -> DataFrame:
    """Computes 7-day and 30-day rolling zone features keyed by role-playing zone_id.

    Using zone_id (from pu_zone_id) lets downstream ML/Feast look up both pickup-zone
    wait/congestion (zone_id = pu_zone_id) and dropoff-zone congestion (zone_id = do_zone_id).
    """
    daily = (
        fact_trips.select(
            F.col("pu_zone_id").alias("zone_id"),
            F.to_date(F.col("date_key").cast("string"), "yyyyMMdd").alias("trip_date"),
            "request_to_pickup_sec",
            "trip_miles",
            "trip_time",
            "total_rider_fare",
        )
        .groupBy("zone_id", "trip_date")
        .agg(
            F.count("*").alias("daily_trips"),
            F.sum(F.coalesce("request_to_pickup_sec", F.lit(0))).alias("daily_wait_sum"),
            F.count("request_to_pickup_sec").alias("daily_wait_cnt"),
            F.sum(F.coalesce("trip_miles", F.lit(0.0))).alias("daily_miles_sum"),
            F.sum(F.coalesce("trip_time", F.lit(0.0))).alias("daily_time_sum"),
            F.sum(F.coalesce("total_rider_fare", F.lit(0.0))).alias("daily_fare_sum"),
        )
        .withColumn("day_epoch", F.unix_timestamp(F.col("trip_date").cast("timestamp")))
    )

    # Calendar-day windows in seconds so skipped days never stretch the window
    win_7d = (
        Window.partitionBy("zone_id")
        .orderBy("day_epoch")
        .rangeBetween(-6 * SECONDS_PER_DAY, 0)
    )
    win_30d = (
        Window.partitionBy("zone_id")
        .orderBy("day_epoch")
        .rangeBetween(-29 * SECONDS_PER_DAY, 0)
    )

    rolled = (
        daily
        .withColumn("zone_trips_7d", F.sum("daily_trips").over(win_7d))
        .withColumn("_wait_sum_7d", F.sum("daily_wait_sum").over(win_7d))
        .withColumn("_wait_cnt_7d", F.sum("daily_wait_cnt").over(win_7d))
        .withColumn("_miles_sum_7d", F.sum("daily_miles_sum").over(win_7d))
        .withColumn("_time_sum_7d", F.sum("daily_time_sum").over(win_7d))
        .withColumn("_fare_sum_7d", F.sum("daily_fare_sum").over(win_7d))
        .withColumn("zone_trips_30d", F.sum("daily_trips").over(win_30d))
        .withColumn("_wait_sum_30d", F.sum("daily_wait_sum").over(win_30d))
        .withColumn("_wait_cnt_30d", F.sum("daily_wait_cnt").over(win_30d))
        .withColumn("_miles_sum_30d", F.sum("daily_miles_sum").over(win_30d))
        .withColumn("_time_sum_30d", F.sum("daily_time_sum").over(win_30d))
        .withColumn("_fare_sum_30d", F.sum("daily_fare_sum").over(win_30d))
    )

    featured = add_feast_timestamps(rolled, "trip_date").select(
        F.col("zone_id").cast("int"),
        "event_timestamp",
        "created",
        F.col("zone_trips_7d").cast("long"),
        safe_divide(F.col("_wait_sum_7d"), F.col("_wait_cnt_7d"), 1).alias("zone_avg_wait_sec_7d"),
        safe_divide(F.col("_miles_sum_7d"), F.col("_time_sum_7d") / 3600.0, 2).alias("zone_avg_speed_mph_7d"),
        safe_divide(F.col("_fare_sum_7d"), F.col("zone_trips_7d"), 2).alias("zone_avg_fare_7d"),
        F.col("zone_trips_30d").cast("long"),
        safe_divide(F.col("_wait_sum_30d"), F.col("_wait_cnt_30d"), 1).alias("zone_avg_wait_sec_30d"),
        safe_divide(F.col("_miles_sum_30d"), F.col("_time_sum_30d") / 3600.0, 2).alias("zone_avg_speed_mph_30d"),
        safe_divide(F.col("_fare_sum_30d"), F.col("zone_trips_30d"), 2).alias("zone_avg_fare_30d"),
    )
    return featured


def build_feat_od_route_stats(fact_trips: DataFrame) -> DataFrame:
    """Computes 30-day rolling Origin->Destination route features keyed by od_pair_id."""
    daily = (
        fact_trips.select(
            "pu_zone_id",
            "do_zone_id",
            F.to_date(F.col("date_key").cast("string"), "yyyyMMdd").alias("trip_date"),
            "trip_miles",
            "trip_time",
            "total_rider_fare",
        )
        .groupBy("pu_zone_id", "do_zone_id", "trip_date")
        .agg(
            F.count("*").alias("daily_trips"),
            F.sum(F.coalesce("trip_miles", F.lit(0.0))).alias("daily_miles_sum"),
            F.sum(F.coalesce("trip_time", F.lit(0.0))).alias("daily_time_sum"),
            F.sum(F.coalesce("total_rider_fare", F.lit(0.0))).alias("daily_fare_sum"),
        )
        .withColumn("day_epoch", F.unix_timestamp(F.col("trip_date").cast("timestamp")))
    )

    win_30d = (
        Window.partitionBy("pu_zone_id", "do_zone_id")
        .orderBy("day_epoch")
        .rangeBetween(-29 * SECONDS_PER_DAY, 0)
    )

    rolled = (
        daily
        .withColumn("od_trips_30d", F.sum("daily_trips").over(win_30d))
        .withColumn("_miles_sum_30d", F.sum("daily_miles_sum").over(win_30d))
        .withColumn("_time_sum_30d", F.sum("daily_time_sum").over(win_30d))
        .withColumn("_fare_sum_30d", F.sum("daily_fare_sum").over(win_30d))
    )

    featured = add_feast_timestamps(rolled, "trip_date").select(
        F.concat_ws("_", F.col("pu_zone_id").cast("string"), F.col("do_zone_id").cast("string")).alias("od_pair_id"),
        F.col("pu_zone_id").cast("int"),
        F.col("do_zone_id").cast("int"),
        "event_timestamp",
        "created",
        F.col("od_trips_30d").cast("long"),
        safe_divide(F.col("_miles_sum_30d"), F.col("od_trips_30d"), 2).alias("od_avg_miles_30d"),
        safe_divide(F.col("_time_sum_30d"), F.col("od_trips_30d"), 1).alias("od_avg_duration_sec_30d"),
        safe_divide(F.col("_fare_sum_30d"), F.col("od_trips_30d"), 2).alias("od_avg_fare_30d"),
        safe_divide(F.col("_miles_sum_30d"), F.col("_time_sum_30d") / 3600.0, 2).alias("od_avg_speed_mph_30d"),
    )
    return featured


def parse_args() -> argparse.Namespace:
    """Parses CLI arguments for Gold source URI, target URI, and optional month filter."""
    parser = argparse.ArgumentParser(description="DP3: Offline Feature Store Builder")
    parser.add_argument("--gold", default="s3a://gold-test", help="Gold bucket URI containing fact_trips")
    parser.add_argument("--features", default="s3a://gold-test", help="Target bucket URI for feat_* Delta tables")
    parser.add_argument("--months", default="all", help="Comma-separated year_months or 'all'")
    return parser.parse_args()


def main() -> None:
    """Entrypoint: reads Gold fact_trips and writes feat_zone_daily_stats and feat_od_route_stats."""
    args = parse_args()
    spark = get_spark_session("DP3_Offline_Features")
    spark.sparkContext.setLogLevel("WARN")

    fact_trips = spark.read.format("delta").load(f"{args.gold}/fact_trips")
    if args.months != "all":
        months = parse_csv_list(args.months)
        fact_trips = fact_trips.filter(F.col("year_month").isin(months))

    print(f"\n[INFO] Building DP3 Offline Feature tables from {args.gold}/fact_trips...")

    t0 = time.perf_counter()
    zone_df = build_feat_zone_daily_stats(fact_trips)
    zone_path = f"{args.features}/feat_zone_daily_stats"
    write_overwrite(zone_df, zone_path)
    zone_cnt = spark.read.format("delta").load(zone_path).count()
    print(f"  -> [feat_zone_daily_stats] rows={zone_cnt:,} ({time.perf_counter() - t0:.1f}s)")

    t1 = time.perf_counter()
    od_df = build_feat_od_route_stats(fact_trips)
    od_path = f"{args.features}/feat_od_route_stats"
    write_overwrite(od_df, od_path)
    od_cnt = spark.read.format("delta").load(od_path).count()
    print(f"  -> [feat_od_route_stats] rows={od_cnt:,} ({time.perf_counter() - t1:.1f}s)")

    print("\n[SUCCESS] DP3 Offline Feature Store build completed!")
    spark.stop()


if __name__ == "__main__":
    main()
