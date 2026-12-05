"""DP2 (Part 3): Silver -> Gold Star Schema, OBT, and BI Marts.

Reads strictly from Silver Delta tables and writes Gold Delta tables:
  Dimensions : dim_zone, dim_company, dim_date, dim_rider, dim_driver (SCD Type 2)
  Fact & OBT : fact_trips (point-in-time driver_sk), obt_trips (denormalized wide table)
  Marts      : mart_daily_zone_revenue, mart_driver_monthly, mart_rider_segment_monthly
"""
from __future__ import annotations
import argparse
import time
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_session import get_spark_session

COMPANIES = [
    ("HV0002", "Juno"),
    ("HV0003", "Uber"),
    ("HV0004", "Via"),
    ("HV0005", "Lyft"),
]


def write_overwrite(df: DataFrame, path: str) -> None:
    """Overwrites a dimension or mart Delta table with schema replacement."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )


def write_month_partition(df: DataFrame, path: str, month: str) -> None:
    """Atomically overwrites one year_month partition using Delta replaceWhere."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"year_month = '{month}'")
        .option("mergeSchema", "true")
        .partitionBy("year_month")
        .save(path)
    )


def build_dim_zone(spark: SparkSession, silver_uri: str) -> DataFrame:
    """Builds Type 1 dim_zone from silver_taxi_zones."""
    zones = spark.read.format("delta").load(f"{silver_uri}/silver_taxi_zones")
    return zones.select("zone_id", "borough", "zone_name", "service_zone")


def build_dim_company(spark: SparkSession) -> DataFrame:
    """Builds static Type 1 dim_company mapping HVFHV license codes to brand names."""
    rows = [
        F.struct(F.lit(code).alias("company_key"), F.lit(name).alias("company_name"))
        for code, name in COMPANIES
    ]
    return spark.range(1).select(F.explode(F.array(*rows)).alias("c")).select("c.*")


def build_dim_date(spark: SparkSession) -> DataFrame:
    """Generates a full 5-year calendar (2023-01-01 to 2027-12-31) for dim_date.

    Covering 2023 through 2027 guarantees partial builds and future streaming
    events never fail date_key joins.
    """
    bounds = spark.range(1).select(
        F.to_date(F.lit("2023-01-01")).alias("start_date"),
        F.to_date(F.lit("2027-12-31")).alias("end_date"),
    )

    dates = bounds.select(
        F.explode(F.sequence("start_date", "end_date", F.expr("interval 1 day"))).alias("full_date")
    )

    return dates.select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        "full_date",
        F.year("full_date").alias("year"),
        F.month("full_date").alias("month"),
        F.dayofmonth("full_date").alias("day"),
        F.dayofweek("full_date").alias("day_of_week"),
        F.date_format("full_date", "EEEE").alias("day_name"),
        F.dayofweek("full_date").isin(1, 7).alias("is_weekend"),
        F.date_format("full_date", "yyyy-MM").alias("year_month"),
    )


def build_dim_rider(spark: SparkSession, silver_uri: str) -> DataFrame:
    """Builds Type 1 dim_rider from silver_riders without Silver audit columns."""
    riders = spark.read.format("delta").load(f"{silver_uri}/silver_riders")
    return riders.select(
        "rider_id",
        "signup_date",
        "home_zone_id",
        "membership_tier",
        "preferred_company",
        "account_type",
    )


def build_dim_driver(spark: SparkSession, silver_uri: str) -> DataFrame:
    """Builds SCD Type 2 dim_driver with deterministic driver_sk and standard validity columns."""
    scd2 = spark.read.format("delta").load(f"{silver_uri}/silver_drivers_scd2")

    # Support either Silver naming (effective_from/to) or Gold naming (valid_from/to_ts)
    if "effective_from" in scd2.columns:
        valid_from_col = "effective_from"
        valid_to_col = "effective_to"
    else:
        valid_from_col = "valid_from_ts"
        valid_to_col = "valid_to_ts"

    return scd2.select(
        F.xxhash64(F.col("driver_id"), F.col(valid_from_col).cast("string")).alias("driver_sk"),
        "driver_id",
        "hvfhs_license_num",
        "vehicle_type",
        "driver_tier",
        "onboard_date",
        F.col(valid_from_col).alias("valid_from_ts"),
        F.col(valid_to_col).alias("valid_to_ts"),
        "is_current",
    )


def compute_request_to_pickup_sec() -> F.Column:
    """Computes request-to-pickup wait time in seconds (0% null across all companies).

    Drops negative wall-clock values (e.g. DST fall-back clock jumps) as NULL.
    """
    diff_sec = F.unix_timestamp("t.pickup_datetime") - F.unix_timestamp("t.request_datetime")
    return F.when(diff_sec >= 0, diff_sec).otherwise(F.lit(None).cast("long"))


def compute_avg_speed_mph() -> F.Column:
    """Computes average trip speed in mph (NULL when trip_time is 0 to avoid divide-by-zero)."""
    hours = F.col("t.trip_time") / 3600.0
    return F.when(F.col("t.trip_time") > 0, F.round(F.col("t.trip_miles") / hours, 2)).otherwise(
        F.lit(None).cast("double")
    )


def compute_total_rider_fare() -> F.Column:
    """Sums all mandatory passenger fare components (excluding optional tips)."""
    total = (
        F.coalesce(F.col("t.base_passenger_fare"), F.lit(0.0))
        + F.coalesce(F.col("t.tolls"), F.lit(0.0))
        + F.coalesce(F.col("t.bcf"), F.lit(0.0))
        + F.coalesce(F.col("t.sales_tax"), F.lit(0.0))
        + F.coalesce(F.col("t.congestion_surcharge"), F.lit(0.0))
        + F.coalesce(F.col("t.airport_fee"), F.lit(0.0))
        + F.coalesce(F.col("t.cbd_congestion_fee"), F.lit(0.0))
    )
    return F.round(total, 2)


def build_fact_trips(trips_month: DataFrame, dim_driver: DataFrame) -> DataFrame:
    """Joins trips to the exact SCD2 driver version active at pickup_datetime."""
    t = trips_month.alias("t")
    d = F.broadcast(
        dim_driver.select("driver_sk", "driver_id", "valid_from_ts", "valid_to_ts")
    ).alias("d")

    # Point-in-time range join: pickup_datetime falls inside [valid_from_ts, valid_to_ts)
    point_in_time_cond = (
        (F.col("t.driver_id") == F.col("d.driver_id"))
        & (F.col("t.pickup_datetime") >= F.col("d.valid_from_ts"))
        & (F.col("t.pickup_datetime") < F.col("d.valid_to_ts"))
    )

    return t.join(d, point_in_time_cond, "left").select(
        F.col("t.trip_id"),
        F.col("t.year_month"),
        F.date_format("t.pickup_datetime", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("t.rider_id"),
        F.col("d.driver_sk"),
        F.col("t.driver_id"),
        F.col("t.hvfhs_license_num").alias("company_key"),
        F.col("t.PULocationID").alias("pu_zone_id"),
        F.col("t.DOLocationID").alias("do_zone_id"),
        F.col("t.request_datetime"),
        F.col("t.pickup_datetime"),
        F.col("t.dropoff_datetime"),
        F.hour("t.pickup_datetime").cast("int").alias("pickup_hour"),
        compute_request_to_pickup_sec().alias("request_to_pickup_sec"),
        F.col("t.trip_miles"),
        F.col("t.trip_time"),
        compute_avg_speed_mph().alias("avg_speed_mph"),
        F.col("t.base_passenger_fare"),
        F.col("t.tolls"),
        F.col("t.bcf"),
        F.col("t.sales_tax"),
        F.col("t.congestion_surcharge"),
        F.col("t.airport_fee"),
        F.col("t.cbd_congestion_fee"),
        compute_total_rider_fare().alias("total_rider_fare"),
        F.col("t.tips"),
        F.col("t.driver_pay"),
        F.col("t.shared_request_flag"),
        F.col("t.shared_match_flag"),
        F.col("t.wav_request_flag"),
        F.col("t.wav_match_flag"),
        F.col("t.access_a_ride_flag"),
    )


def build_obt_trips(fact_month: DataFrame, dims: dict[str, DataFrame]) -> DataFrame:
    """Denormalizes fact_trips with all 5 dimensions into a join-free One Big Table."""
    rider = dims["rider"].select(
        "rider_id",
        "membership_tier",
        "account_type",
        F.col("home_zone_id").alias("rider_home_zone_id"),
        F.col("signup_date").alias("rider_signup_date"),
    )
    drv = dims["driver"].select(
        "driver_sk",
        "vehicle_type",
        "driver_tier",
        F.col("valid_from_ts").alias("driver_version_from_ts"),
    )
    pu_zone = dims["zone"].select(
        F.col("zone_id").alias("pu_zone_id"),
        F.col("zone_name").alias("pu_zone_name"),
        F.col("borough").alias("pu_borough"),
    )
    do_zone = dims["zone"].select(
        F.col("zone_id").alias("do_zone_id"),
        F.col("zone_name").alias("do_zone_name"),
        F.col("borough").alias("do_borough"),
    )
    dt = dims["date"].select("date_key", "day_of_week", "day_name", "is_weekend")

    return (
        fact_month.join(rider, "rider_id", "left")
        .join(F.broadcast(drv), "driver_sk", "left")
        .join(F.broadcast(pu_zone), "pu_zone_id", "left")
        .join(F.broadcast(do_zone), "do_zone_id", "left")
        .join(F.broadcast(dims["company"]), "company_key", "left")
        .join(F.broadcast(dt), "date_key", "left")
    )


def build_marts(spark: SparkSession, gold_uri: str) -> dict[str, DataFrame]:
    """Builds compact BI marts using pruned column scans on fact_trips and obt_trips."""
    fact = spark.read.format("delta").load(f"{gold_uri}/fact_trips")
    obt = spark.read.format("delta").load(f"{gold_uri}/obt_trips")

    # mart_driver_monthly only needs fact_trips columns (skips wide obt_trips)
    mart_driver = (
        fact.select("driver_id", "year_month", "trip_miles", "driver_pay", "tips")
        .groupBy("driver_id", "year_month")
        .agg(
            F.count("*").alias("trips"),
            F.sum("trip_miles").alias("total_miles"),
            F.sum("driver_pay").alias("total_driver_pay"),
            F.sum("tips").alias("total_tips"),
        )
        .withColumn("avg_pay_per_trip", F.col("total_driver_pay") / F.col("trips"))
    )

    mart_daily_zone = (
        obt.select(
            "date_key", "pu_zone_id", "pu_zone_name", "pu_borough", "company_name",
            "base_passenger_fare", "total_rider_fare", "tips", "driver_pay",
            "trip_miles", "trip_time", "request_to_pickup_sec",
        )
        .withColumn("trip_date", F.to_date(F.col("date_key").cast("string"), "yyyyMMdd"))
        .groupBy("trip_date", "date_key", "pu_zone_id", "pu_zone_name", "pu_borough", "company_name")
        .agg(
            F.count("*").alias("trips"),
            F.sum("base_passenger_fare").alias("total_base_fare"),
            F.sum("total_rider_fare").alias("total_rider_fare"),
            F.sum("tips").alias("total_tips"),
            F.sum("driver_pay").alias("total_driver_pay"),
            F.avg("trip_miles").alias("avg_trip_miles"),
            F.avg("trip_time").alias("avg_trip_time_sec"),
            F.avg("request_to_pickup_sec").alias("avg_request_to_pickup_sec"),
            F.sum("trip_miles").alias("_sum_miles"),
            F.sum("trip_time").alias("_sum_time_sec"),
        )
        .withColumn(
            "avg_speed_mph",
            F.when(F.col("_sum_time_sec") > 0, F.round(F.col("_sum_miles") / (F.col("_sum_time_sec") / 3600.0), 2)).otherwise(
                F.lit(None).cast("double")
            ),
        )
        .drop("_sum_miles", "_sum_time_sec")
    )

    mart_rider_segment = (
        obt.select("year_month", "membership_tier", "account_type", "rider_id", "base_passenger_fare")
        .groupBy("year_month", "membership_tier", "account_type")
        .agg(
            F.countDistinct("rider_id").alias("active_riders"),
            F.count("*").alias("trips"),
            F.sum("base_passenger_fare").alias("total_fare"),
            F.avg("base_passenger_fare").alias("avg_fare"),
        )
    )

    return {
        "mart_daily_zone_revenue": mart_daily_zone,
        "mart_driver_monthly": mart_driver,
        "mart_rider_segment_monthly": mart_rider_segment,
    }


def parse_args() -> argparse.Namespace:
    """Parses CLI arguments for Silver/Gold URIs, target months, and stage subset."""
    parser = argparse.ArgumentParser(description="DP2: Silver to Gold Transformation")
    parser.add_argument("--silver", default="s3a://silver-test", help="Source Silver bucket URI")
    parser.add_argument("--gold", default="s3a://gold-test", help="Target Gold bucket URI")
    parser.add_argument("--months", default="all", help="Comma-separated months or 'all'")
    parser.add_argument("--tables", default="all", help="Comma-separated subset: dims,fact,obt,marts or 'all'")
    return parser.parse_args()


def parse_csv_list(raw_value: str) -> list[str]:
    """Splits a comma-separated CLI string into a clean list of non-empty items."""
    items = []
    for part in raw_value.split(","):
        cleaned = part.strip()
        if cleaned:
            items.append(cleaned)
    return items


def main() -> None:
    """Orchestrates Gold dimension, fact, OBT, and mart builds."""
    args = parse_args()

    if args.tables == "all":
        stages = {"dims", "fact", "obt", "marts"}
    else:
        stages = set(parse_csv_list(args.tables))

    spark = get_spark_session("DP2_Silver_to_Gold")
    spark.sparkContext.setLogLevel("WARN")

    silver_trips = spark.read.format("delta").load(f"{args.silver}/silver_trips")

    if args.months == "all":
        month_rows = silver_trips.select("year_month").distinct().collect()
        months = sorted(row["year_month"] for row in month_rows)
    else:
        months = parse_csv_list(args.months)

    print(f"[INFO] Building Gold stages={sorted(stages)} for months={months}")

    if "dims" in stages:
        dim_dfs = {
            "dim_zone": build_dim_zone(spark, args.silver),
            "dim_company": build_dim_company(spark),
            "dim_date": build_dim_date(spark),
            "dim_rider": build_dim_rider(spark, args.silver),
            "dim_driver": build_dim_driver(spark, args.silver),
        }
        for name, df in dim_dfs.items():
            t0 = time.perf_counter()
            write_overwrite(df, f"{args.gold}/{name}")
            cnt = spark.read.format("delta").load(f"{args.gold}/{name}").count()
            print(f"  -> [{name}] rows={cnt:,} ({time.perf_counter() - t0:.1f}s)")

    dims = {
        "zone": spark.read.format("delta").load(f"{args.gold}/dim_zone"),
        "company": spark.read.format("delta").load(f"{args.gold}/dim_company"),
        "date": spark.read.format("delta").load(f"{args.gold}/dim_date"),
        "rider": spark.read.format("delta").load(f"{args.gold}/dim_rider"),
        "driver": spark.read.format("delta").load(f"{args.gold}/dim_driver"),
    }

    for month in months:
        if "fact" in stages:
            t0 = time.perf_counter()
            trips_m = silver_trips.filter(F.col("year_month") == month)
            fact_m = build_fact_trips(trips_m, dims["driver"])
            write_month_partition(fact_m, f"{args.gold}/fact_trips", month)
            cnt = spark.read.format("delta").load(f"{args.gold}/fact_trips").filter(F.col("year_month") == month).count()
            print(f"  -> [fact_trips:{month}] rows={cnt:,} ({time.perf_counter() - t0:.1f}s)")

        if "obt" in stages:
            t0 = time.perf_counter()
            fact_m = spark.read.format("delta").load(f"{args.gold}/fact_trips").filter(F.col("year_month") == month)
            obt_m = build_obt_trips(fact_m, dims)
            write_month_partition(obt_m, f"{args.gold}/obt_trips", month)
            cnt = spark.read.format("delta").load(f"{args.gold}/obt_trips").filter(F.col("year_month") == month).count()
            print(f"  -> [obt_trips:{month}] rows={cnt:,} ({time.perf_counter() - t0:.1f}s)")

    if "marts" in stages:
        for name, df in build_marts(spark, args.gold).items():
            t0 = time.perf_counter()
            write_overwrite(df, f"{args.gold}/{name}")
            cnt = spark.read.format("delta").load(f"{args.gold}/{name}").count()
            print(f"  -> [{name}] rows={cnt:,} ({time.perf_counter() - t0:.1f}s)")

    print("\n[SUCCESS] Silver -> Gold transformation completed!")
    spark.stop()


if __name__ == "__main__":
    main()