# DP2 Plan: Bronze $\rightarrow$ Silver (Clean, Unify & Optimize)

**DP2** transforms raw, unvalidated Delta tables in **Bronze** (`s3a://bronze-test` / `s3a://bronze`) into clean, deduplicated, strongly typed, and query-optimized Delta tables in **Silver** (`s3a://silver-test` / `s3a://silver`).

---

## 1. Architecture Overview

```
Bronze (s3a://bronze-test)                   Silver (s3a://silver-test)
├── raw_trips             ──(Clean/Unify)──► ├── silver_trips          (partitioned by year_month)
├── raw_riders            ──(Cast/Validate)► ├── silver_riders
└── raw_driver_snapshots  ──(SCD Type 2)───► └── silver_drivers_scd2
```

---

## 2. Problems to Solve & Cleaning Rules

### A. `raw_trips` $\rightarrow$ `silver_trips`

1. **Deduplication (~2% Injected Duplicates)**
   * **Problem**: Upstream CSVs contain ~2% duplicate `trip_id` rows (both within the same file and across batches). Moreover, re-running Bronze ingestion in `append` mode can introduce duplicate records.
   * **Solution**: Deduplicate by `trip_id` using a deterministic window function:
     ```python
     ROW_NUMBER() OVER (PARTITION BY trip_id ORDER BY _ingested_at DESC) = 1
     ```
   * **Verification**: Cross-check removed duplicate IDs against `s3a://dept-source-test/_truth/duplicates_*.parquet`.

2. **Schema Unification (3 Schema Eras: v1, v2, v3)**
   * **Problem**:
     * **v1** (`2024-01` – `2024-12`): Baseline columns (`tips` present, no `cbd_congestion_fee`).
     * **v2** (`2025-01` – `2025-06`): Adds `cbd_congestion_fee`.
     * **v3** (`2025-07` – `2025-12`): Renames `tips` $\rightarrow$ `tip_amount`, drops `access_a_ride_flag`, and changes `trip_time` from integer seconds to decimal float.
   * **Solution**:
     * Merge renamed columns: `F.coalesce(F.col("tip_amount"), F.col("tips")).alias("tips")`, then drop `tip_amount`.
     * Normalize `cbd_congestion_fee`: coalesce nulls to `0.0` for pre-`2025-01` rows.
     * Keep `access_a_ride_flag` as nullable `StringType` (null for `2025-07+`).

3. **Explicit Type Casting (String $\rightarrow$ Typed Schema)**
   * **Problem**: DP1 reads raw CSVs without `inferSchema` (to avoid 2x network I/O and type conflicts), so all CSV columns in `raw_trips` are stored as `StringType`.
   * **Solution**: Explicitly cast every column in Silver:
     * **Timestamps**: `request_datetime`, `on_scene_datetime`, `pickup_datetime`, `dropoff_datetime` $\rightarrow$ `TimestampType`
     * **Integers**: `PULocationID`, `DOLocationID` $\rightarrow$ `IntegerType`
     * **Doubles**: `trip_miles`, `trip_time`, `base_passenger_fare`, `tolls`, `bcf`, `sales_tax`, `congestion_surcharge`, `airport_fee`, `tips`, `driver_pay`, `cbd_congestion_fee` $\rightarrow$ `DoubleType`
     * **Strings**: `trip_id`, `rider_id`, `driver_id`, `hvfhs_license_num`, `dispatching_base_num`, `originating_base_num`, boolean/char flags (`shared_request_flag`, `shared_match_flag`, `access_a_ride_flag`, `wav_request_flag`, `wav_match_flag`), `year_month` $\rightarrow$ `StringType`

4. **Data Quality Gates**
   * Reject/quarantine rows where primary/foreign keys (`trip_id`, `rider_id`, `driver_id`, `pickup_datetime`) are `NULL`.
   * Filter invalid physics/metrics (e.g., `trip_miles < 0`, `trip_time <= 0`, `dropoff_datetime < pickup_datetime`).

---

### B. `raw_driver_snapshots` $\rightarrow$ `silver_drivers_scd2` (SCD Type 2)

* **Problem**: `raw_driver_snapshots` contains monthly snapshots (`driver_id`, `hvfhs_license_num`, `vehicle_type`, `driver_tier`, `onboard_date`, `updated_at`, `_snapshot`). Tracking only the latest state loses historical accuracy for past trips.
* **Solution**: Build a **Slowly Changing Dimension Type 2** table:
  * Detect attribute changes (`hvfhs_license_num`, `vehicle_type`, `driver_tier`) across snapshots per `driver_id` using `LAG(...) OVER (PARTITION BY driver_id ORDER BY updated_at)`.
  * Generate `effective_from`, `effective_to` (`9999-12-31` for active records), and `is_current` (`true`/`false`).
* **Verification**: Cross-check detected changes against `s3a://dept-source-test/_truth/driver_changes.parquet`.

---

### C. `raw_riders` $\rightarrow$ `silver_riders`

* **Solution**: Deduplicate on `rider_id`, validate non-null `rider_id`, cast `signup_date` to `DateType` / `TimestampType` and `home_zone_id` to `IntegerType`.

---

## 3. Performance & Storage Optimization Benchmarks

### A. 4-Way Join Skew Benchmark (`02_skew_benchmark.py`)
Join `silver_trips` (skewed toward top drivers and airport hubs) with `silver_drivers_scd2` (current drivers) across 4 isolated Spark runs, capturing Spark History Server (`:18080`) screenshots and execution times:

| Variant | Strategy | What It Demonstrates |
| :--- | :--- | :--- |
| **1. Baseline** | Sort-Merge Join (`AQE = false`) | Straggler tasks & severe partition skew |
| **2. AQE** | `spark.sql.adaptive.enabled = true`, `skewJoin.enabled = true` | Automatic runtime skew splitting |
| **3. Salting** | Random salt `0..N-1` on `driver_id` + explode dimension | Manual even key distribution across 4 cores |
| **4. Broadcast** | `F.broadcast(drivers_df)` | Zero shuffle stage; fastest execution |

### B. Delta Storage Optimization (Compaction + Z-Ordering)
* Run `OPTIMIZE` on `silver_trips` to compact small files into ~128 MB Parquet files.
* Apply `ZORDER BY (driver_id, PULocationID)` so non-time `WHERE` queries skip irrelevant files via Min/Max statistics.
* Benchmark a `WHERE driver_id = '...'` query **before vs. after** optimization.

---

## 4. Execution Order

1. Create `silver-test` bucket in MinIO.
2. Implement `spark_jobs/bronze_to_silver.py` (Trips clean/unify + Riders + Drivers SCD2).
3. Run & validate Silver row counts and duplicate/SCD2 accuracy against `_truth/`.
4. Implement & run `spark_jobs/skew_benchmark.py` (4 runs logged to Spark History Server `:18080`).
5. Run Delta `OPTIMIZE` + `ZORDER BY` benchmark.

---

## 5. Future Improvements & Notes

* **DP1 Idempotency (`spark_jobs/raw_to_bronze.py`)**: Currently writes `raw_trips` with `.mode("append")`, so re-running a month (e.g. `2024-11`) appends a duplicate partition into Bronze. In the future, switch to `.mode("overwrite").option("replaceWhere", f"year_month = '{month}'")` so Bronze re-runs are idempotent.
* **DP2 Spill Optimization (`--executor-memory`)**: Initial 5-month `bronze_to_silver.py` run (`app-20261128034655-0000`, 25 min) spilled **84.06 GiB in memory / 21.59 GiB to disk** under `--executor-memory 2G` across 4 cores. Future optimization candidates: bump `--executor-memory 4G`, test `dropDuplicates(["trip_id"])` vs `ROW_NUMBER()`, or tune `spark.sql.shuffle.partitions`.

---

## 6. How to Run & Test DP2

> **Prerequisites**: Start the Docker stack (`minio`, `spark-master`, `spark-worker`, `spark-history`) and ensure `s3://silver-test` exists.

### A. Run Unit & Delta I/O Tests (Isolated, No MinIO Writes)

```powershell
# 1. Silver schema contracts, dedup, DST filter, SCD2, and local Delta replaceWhere tests
docker cp tests/test_bronze_to_silver.py nyc-spark-master:/tmp/test_bronze_to_silver.py
docker exec nyc-spark-master /opt/spark/bin/spark-submit --master local[2] /tmp/test_bronze_to_silver.py
docker exec -u root nyc-spark-master rm -f /tmp/test_bronze_to_silver.py

# 2. Skew benchmark consistency tests (baseline == aqe == salting == broadcast)
docker cp tests/test_skew_benchmark.py nyc-spark-master:/tmp/test_skew_benchmark.py
docker exec nyc-spark-master /opt/spark/bin/spark-submit --master local[2] /tmp/test_skew_benchmark.py
docker exec -u root nyc-spark-master rm -f /tmp/test_skew_benchmark.py
```

### B. Run Bronze $\rightarrow$ Silver Transformation

```powershell
# Full test slice (all available months in s3a://bronze-test)
docker exec -it nyc-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --driver-memory 2G `
  --executor-memory 4G `
  /opt/spark-apps/bronze_to_silver.py

# Or target a single month (e.g. 2024-11)
docker exec -it nyc-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --driver-memory 2G `
  --executor-memory 4G `
  /opt/spark-apps/bronze_to_silver.py --months 2024-11
```

### C. Verify Silver Against Generator `_truth`

```powershell
docker exec -it nyc-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --driver-memory 2G `
  --executor-memory 4G `
  /opt/spark-apps/validate_silver.py
```

### D. Run the 4-Way Join Skew Benchmark (`2024-11` Trips $\bowtie$ Riders)

Run each strategy separately so all 4 appear as distinct applications (`SkewBench_1_baseline` to `SkewBench_4_broadcast`) in the **Spark History Server** ([http://localhost:18080](http://localhost:18080)):

```powershell
# 1. Baseline (Sort-Merge Join, AQE OFF)
docker exec -it nyc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 3G --executor-memory 4G /opt/spark-apps/skew_benchmark.py --strategy baseline

# 2. AQE (Adaptive Query Execution + Skew Join Splitting)
docker exec -it nyc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 3G --executor-memory 4G /opt/spark-apps/skew_benchmark.py --strategy aqe

# 3. Salting (Manual key salting, K=8)
docker exec -it nyc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 3G --executor-memory 4G /opt/spark-apps/skew_benchmark.py --strategy salting

# 4. Broadcast Hash Join
docker exec -it nyc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 3G --executor-memory 4G /opt/spark-apps/skew_benchmark.py --strategy broadcast
```


