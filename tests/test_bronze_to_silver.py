"""Unit and Delta I/O smoke tests for spark_jobs/bronze_to_silver.py.

Runs inside the Spark container (where PySpark + Delta JARs live) using local
temporary directories so s3://bronze-test and s3://silver-test are never modified.
"""
from __future__ import annotations
import datetime
import shutil
import sys
import tempfile

sys.path.insert(0, "/opt/spark-apps")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, TimestampType

from bronze_to_silver import (
    apply_schema_contract,
    build_driver_scd2,
    deduplicate_by_key,
    filter_valid_trips,
    load_contracts,
    transform_drivers_scd2,
    transform_riders,
    transform_trips,
)


def make_local_spark() -> SparkSession:
    """Creates a local-mode SparkSession with Delta Lake extensions for isolated testing."""
    return (
        SparkSession.builder.master("local[2]")
        .appName("Test_Bronze_to_Silver")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def test_schema_contract_and_cleaning(spark: SparkSession, contracts: dict) -> None:
    """Verifies schema unification across v1/v3, nullable tips, dedup, and physics filters."""
    trip_contract = contracts["trips"]

    # 1. Mixed v1 + v3 rows + duplicate + invalid row + unexpected column
    rows = [
        # Valid v1 row (has tips=5.0, no cbd_congestion_fee)
        ("T1", "R1", "D1", "HV0003", "B1", "B1",
         "2024-11-01 00:00:00", "2024-11-01 00:01:00", "2024-11-01 00:02:00", "2024-11-01 00:12:00",
         "87", "170", "4.5", "600", "20.0", "0", "0.5", "1.5", "2.75", "0",
         "5.0", None, None, "18.0", "N", "N", "N", "N", "N", "2024-11", "f1.csv",
         datetime.datetime(2026, 11, 22, 10, 0), "extra_junk"),
        # Duplicate T1 with newer _ingested_at (should win)
        ("T1", "R1", "D1", "HV0003", "B1", "B1",
         "2024-11-01 00:00:00", "2024-11-01 00:01:00", "2024-11-01 00:02:00", "2024-11-01 00:12:00",
         "87", "170", "4.5", "600", "20.0", "0", "0.5", "1.5", "2.75", "0",
         "5.0", None, None, "18.0", "N", "N", "N", "N", "N", "2024-11", "f2.csv",
         datetime.datetime(2026, 11, 22, 11, 0), "extra_junk"),
        # Valid v3 row (has tip_amount=3.25, tips=None, cbd=1.5, decimal trip_time, no access_a_ride)
        ("T2", "R2", "D2", "HV0003", "B1", "B1",
         "2025-08-01 00:00:00", "2025-08-01 00:01:00", "2025-08-01 00:02:00", "2025-08-01 00:12:00",
         "113", "158", "2.0", "780.9", "22.0", "0", "0.5", "1.5", "2.75", "0",
         None, "3.25", "1.5", "15.0", "N", "N", None, "N", "N", "2025-08", "f3.csv",
         datetime.datetime(2026, 11, 22, 10, 0), "extra_junk"),
        # Missing/null tip row (must stay NULL, NOT 0.0)
        ("T3", "R3", "D3", "HV0003", "B1", "B1",
         "2025-08-01 01:00:00", "2025-08-01 01:01:00", "2025-08-01 01:02:00", "2025-08-01 01:12:00",
         "113", "158", "1.0", "300.0", "12.0", "0", "0.5", "1.0", "2.75", "0",
         None, None, "1.5", "10.0", "N", "N", None, "N", "N", "2025-08", "f3.csv",
         datetime.datetime(2026, 11, 22, 10, 0), "extra_junk"),
        # Invalid row: negative miles (must be filtered out)
        ("T_BAD", "R3", "D3", "HV0003", "B1", "B1",
         "2025-08-01 01:00:00", "2025-08-01 01:01:00", "2025-08-01 01:02:00", "2025-08-01 01:12:00",
         "113", "158", "-1.0", "300.0", "12.0", "0", "0.5", "1.0", "2.75", "0",
         None, "1.0", "1.5", "10.0", "N", "N", None, "N", "N", "2025-08", "f3.csv",
         datetime.datetime(2026, 11, 22, 10, 0), "extra_junk"),
        # Valid DST Fall-Back row: Nov 1st Sunday 01:53 EDT -> 01:13 EST, trip_time=1224 (must KEEP)
        ("T_DST_OK", "R1", "D1", "HV0003", "B1", "B1",
         "2024-11-03 01:50:00", "2024-11-03 01:53:00", "2024-11-03 01:53:15", "2024-11-03 01:13:39",
         "87", "170", "4.5", "1224", "20.0", "0", "0.5", "1.5", "2.75", "0",
         "2.0", None, None, "18.0", "N", "N", "N", "N", "N", "2024-11", "f1.csv",
         datetime.datetime(2026, 11, 22, 10, 0), "extra_junk"),
        # Invalid non-DST negative duration in August (must be REJECTED)
        ("T_AUG_NEG", "R2", "D2", "HV0003", "B1", "B1",
         "2025-08-03 01:50:00", "2025-08-03 01:53:00", "2025-08-03 01:53:15", "2025-08-03 01:13:39",
         "113", "158", "2.0", "1224.0", "22.0", "0", "0.5", "1.5", "2.75", "0",
         None, "1.0", "1.5", "15.0", "N", "N", None, "N", "N", "2025-08", "f3.csv",
         datetime.datetime(2026, 11, 22, 10, 0), "extra_junk"),
        # Invalid Nov DST ride whose trip_time does NOT match +3600s (must be REJECTED)
        ("T_DST_BAD_TIME", "R1", "D1", "HV0003", "B1", "B1",
         "2024-11-03 01:50:00", "2024-11-03 01:53:00", "2024-11-03 01:53:15", "2024-11-03 01:13:39",
         "87", "170", "4.5", "50", "20.0", "0", "0.5", "1.5", "2.75", "0",
         "2.0", None, None, "18.0", "N", "N", "N", "N", "N", "2024-11", "f1.csv",
         datetime.datetime(2026, 11, 22, 10, 0), "extra_junk"),
    ]
    cols = [
        "trip_id", "rider_id", "driver_id", "hvfhs_license_num", "dispatching_base_num", "originating_base_num",
        "request_datetime", "on_scene_datetime", "pickup_datetime", "dropoff_datetime",
        "PULocationID", "DOLocationID", "trip_miles", "trip_time", "base_passenger_fare", "tolls", "bcf",
        "sales_tax", "congestion_surcharge", "airport_fee", "tips", "tip_amount", "cbd_congestion_fee",
        "driver_pay", "shared_request_flag", "shared_match_flag", "access_a_ride_flag",
        "wav_request_flag", "wav_match_flag", "year_month", "_source_file", "_ingested_at", "unexpected_col",
    ]
    df = spark.createDataFrame(rows, cols)

    contracted = apply_schema_contract(df, trip_contract, "test_trips")
    assert "tip_amount" not in contracted.columns
    assert "unexpected_col" not in contracted.columns
    assert isinstance(contracted.schema["pickup_datetime"].dataType, TimestampType)
    assert isinstance(contracted.schema["PULocationID"].dataType, IntegerType)
    assert isinstance(contracted.schema["trip_time"].dataType, DoubleType)

    cleaned = filter_valid_trips(deduplicate_by_key(contracted, "trip_id", [F.col("_ingested_at").desc()]))
    res = {r["trip_id"]: r.asDict() for r in cleaned.collect()}

    assert set(res.keys()) == {"T1", "T2", "T3", "T_DST_OK"}, f"Expected T1,T2,T3,T_DST_OK, got {res.keys()}"
    assert res["T1"]["_source_file"] == "f2.csv"
    assert res["T1"]["tips"] == 5.0
    assert res["T1"]["cbd_congestion_fee"] == 0.0
    assert res["T2"]["tips"] == 3.25
    assert res["T2"]["trip_time"] == 780.9
    assert res["T3"]["tips"] is None, f"Expected nullable tips to stay None, got {res['T3']['tips']}"

    # 2. v1-only subset (no tip_amount, no cbd_congestion_fee columns in schema)
    v1_df = df.filter(F.col("year_month") == "2024-11").drop("tip_amount", "cbd_congestion_fee", "unexpected_col")
    v1_res = apply_schema_contract(v1_df, trip_contract, "test_v1_only").collect()
    assert v1_res[0]["tips"] == 5.0
    assert v1_res[0]["cbd_congestion_fee"] == 0.0
    print("[PASS] test_schema_contract_and_cleaning")


def test_scd2(spark: SparkSession) -> None:
    """Verifies unchanged driver snapshots collapse and valid intervals are chained properly."""
    rows = [
        ("D1", "HV0003", "ev", "gold", datetime.date(2023, 9, 27), datetime.datetime(2023, 9, 27, 0, 0), "f0", "initial", datetime.datetime(2026, 11, 22, 10, 0)),
        ("D1", "HV0003", "ev", "gold", datetime.date(2023, 9, 27), datetime.datetime(2023, 9, 27, 0, 0), "f1", "2024-11", datetime.datetime(2026, 11, 22, 10, 0)),
        ("D1", "HV0003", "sedan", "gold", datetime.date(2023, 9, 27), datetime.datetime(2024, 12, 10, 8, 30), "f2", "2024-12", datetime.datetime(2026, 11, 22, 10, 0)),
        ("D1", "HV0003", "sedan", "gold", datetime.date(2023, 9, 27), datetime.datetime(2024, 12, 10, 8, 30), "f3", "2025-01", datetime.datetime(2026, 11, 22, 10, 0)),
    ]
    cols = ["driver_id", "hvfhs_license_num", "vehicle_type", "driver_tier", "onboard_date", "updated_at", "_source_file", "_snapshot", "_ingested_at"]
    df = spark.createDataFrame(rows, cols)

    scd = build_driver_scd2(df).orderBy("effective_from").collect()
    assert len(scd) == 2, f"Expected 2 SCD versions, got {len(scd)}"
    assert scd[0]["vehicle_type"] == "ev" and scd[0]["is_current"] is False
    assert scd[0]["effective_to"] == datetime.datetime(2024, 12, 10, 8, 30)
    assert scd[1]["vehicle_type"] == "sedan" and scd[1]["is_current"] is True
    assert scd[1]["effective_to"] == datetime.datetime(9999, 12, 31, 23, 59, 59)
    print("[PASS] test_scd2")


def test_delta_io_end_to_end(spark: SparkSession, contracts: dict) -> None:
    """Tests real Delta Lake I/O including replaceWhere + partitionBy across two months and idempotent re-run."""
    tmp_dir = tempfile.mkdtemp(prefix="dp2_delta_test_")
    bronze_uri = f"file://{tmp_dir}/bronze"
    silver_uri = f"file://{tmp_dir}/silver"

    try:
        # Write synthetic Bronze tables
        riders = spark.createDataFrame(
            [("R1", datetime.date(2020, 1, 1), 10, "plus", "HV0003", "personal", datetime.datetime(2026, 11, 22, 10, 0))],
            ["rider_id", "signup_date", "home_zone_id", "membership_tier", "preferred_company", "account_type", "_ingested_at"],
        )
        riders.write.format("delta").save(f"{bronze_uri}/raw_riders")

        drivers = spark.createDataFrame(
            [("D1", "HV0003", "ev", "gold", datetime.date(2023, 1, 1), datetime.datetime(2023, 1, 1), "f0", "initial", datetime.datetime(2026, 11, 22, 10, 0))],
            ["driver_id", "hvfhs_license_num", "vehicle_type", "driver_tier", "onboard_date", "updated_at", "_source_file", "_snapshot", "_ingested_at"],
        )
        drivers.write.format("delta").save(f"{bronze_uri}/raw_driver_snapshots")

        trips = spark.createDataFrame(
            [
                ("T1", "R1", "D1", "HV0003", "B1", "B1",
                 "2024-11-01 00:00:00", "2024-11-01 00:01:00", "2024-11-01 00:02:00", "2024-11-01 00:12:00",
                 "87", "170", "4.5", "600", "20.0", "0", "0.5", "1.5", "2.75", "0",
                 "5.0", None, None, "18.0", "N", "N", "N", "N", "N", "2024-11", "f1.csv", datetime.datetime(2026, 11, 22, 10, 0)),
                ("T2", "R1", "D1", "HV0003", "B1", "B1",
                 "2025-08-01 00:00:00", "2025-08-01 00:01:00", "2025-08-01 00:02:00", "2025-08-01 00:12:00",
                 "113", "158", "2.0", "780.9", "22.0", "0", "0.5", "1.5", "2.75", "0",
                 None, "3.25", "1.5", "15.0", "N", "N", None, "N", "N", "2025-08", "f2.csv", datetime.datetime(2026, 11, 22, 10, 0)),
            ],
            ["trip_id", "rider_id", "driver_id", "hvfhs_license_num", "dispatching_base_num", "originating_base_num",
             "request_datetime", "on_scene_datetime", "pickup_datetime", "dropoff_datetime",
             "PULocationID", "DOLocationID", "trip_miles", "trip_time", "base_passenger_fare", "tolls", "bcf",
             "sales_tax", "congestion_surcharge", "airport_fee", "tips", "tip_amount", "cbd_congestion_fee",
             "driver_pay", "shared_request_flag", "shared_match_flag", "access_a_ride_flag",
             "wav_request_flag", "wav_match_flag", "year_month", "_source_file", "_ingested_at"],
        )
        trips.write.format("delta").partitionBy("year_month").save(f"{bronze_uri}/raw_trips")

        # Run full pipeline functions on Delta tables
        transform_riders(spark, bronze_uri, silver_uri, contracts["riders"])
        transform_drivers_scd2(spark, bronze_uri, silver_uri, contracts["drivers"])
        transform_trips(spark, bronze_uri, silver_uri, contracts["trips"], ["2024-11", "2025-08"])

        # Re-run 2024-11 only to verify replaceWhere idempotency
        transform_trips(spark, bronze_uri, silver_uri, contracts["trips"], ["2024-11"])

        silver_trips = spark.read.format("delta").load(f"{silver_uri}/silver_trips")
        assert silver_trips.count() == 2, f"Expected 2 total rows after idempotent rerun, got {silver_trips.count()}"
        assert spark.read.format("delta").load(f"{silver_uri}/silver_riders").count() == 1
        assert spark.read.format("delta").load(f"{silver_uri}/silver_drivers_scd2").count() == 1
        print("[PASS] test_delta_io_end_to_end (Delta replaceWhere + partitionBy + idempotent rerun)")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def main() -> None:
    spark = make_local_spark()
    spark.sparkContext.setLogLevel("ERROR")
    contracts = load_contracts("/opt/spark-apps/silver_contracts.json")
    try:
        test_schema_contract_and_cleaning(spark, contracts)
        test_scd2(spark)
        test_delta_io_end_to_end(spark, contracts)
        print("\nALL TESTS PASSED!")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
