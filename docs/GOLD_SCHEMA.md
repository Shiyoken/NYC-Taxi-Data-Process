# Gold Layer Data Warehouse Design (Star Schema, OBT & Marts)

This document describes the **Gold Layer** schema for the NYC HVFHV Rideshare Data Platform, covering:
1. The **Star Schema** (`fact_trips` + 5 `dim_*` tables), **One Big Table** (`obt_trips`), and **BI Data Marts** (`mart_*`).
2. Storage placement across **Delta Lake on MinIO** (full-scale Lakehouse) and **PostgreSQL** (indexed DWH serving slice & marts).
3. Exact columns, keys, characteristics, and practical query patterns for **BI analytics**, **NYC Map App ML training**, and **real-time streaming integration**.

---

## 1. Architecture & Star Schema Overview

```mermaid
flowchart LR
    DZ["dim_zone (Type 1)<br/>PK: zone_id<br/>265 NYC Zones"]
    DC["dim_company (Type 1)<br/>PK: company_key<br/>4 HVFHV Brands"]
    DDT["dim_date (Type 1)<br/>PK: date_key (yyyyMMdd)<br/>2023-01-01 .. 2027-12-31"]
    DR["dim_rider (Type 1)<br/>PK: rider_id<br/>10M Riders"]
    DDR["dim_driver (SCD Type 2)<br/>PK: driver_sk<br/>valid_from_ts .. valid_to_ts"]

    FT["fact_trips<br/>Grain: 1 Trip (trip_id)<br/>Partition: year_month<br/>~20M rows / month"]

    OBT["obt_trips<br/>Denormalized (~47 cols)<br/>Partition: year_month"]

    M1["mart_daily_zone_revenue"]
    M2["mart_driver_monthly"]
    M3["mart_rider_segment_monthly"]

    DZ -->|"pu_zone_id (Pickup)"| FT
    DZ -->|"do_zone_id (Dropoff)"| FT
    DC -->|"company_key"| FT
    DDT -->|"date_key"| FT
    DR -->|"rider_id"| FT
    DDR -->|"driver_sk (Point-in-Time)"| FT

    FT --> OBT
    FT --> M2
    OBT --> M1
    OBT --> M3
```

### Why Both `date_key` AND `year_month` Exist on `fact_trips`
* **`date_key` (`INT`, format `yyyyMMdd`, e.g. `20241101`)** is the **day-level foreign key** to `dim_date`. It enables fast integer joins and daily filtering (`20241101`..`20241130`) without parsing timestamps.
* **`year_month` (`STRING`, format `yyyy-MM`, e.g. `2024-11`)** is the **Delta Lake physical partition column** (`partitionBy("year_month")`). Partitioning by month keeps ~20M rows per partition folder instead of creating 1,800+ tiny daily folders, and powers atomic `replaceWhere` updates.

### Hybrid Storage Strategy (Lakehouse vs. Warehouse)

| Layer / Table Group | Delta Lake on MinIO (`s3a://gold`) | PostgreSQL (`rideshare_db`, schema `gold`) |
| :--- | :--- | :--- |
| **Dimensions (`dim_*`)** | Full tables | Full tables (with `PRIMARY KEY`s) |
| **Marts (`mart_*`)** | Full tables | Full tables |
| **`fact_trips` & `obt_trips`** | **Full 24 months** (~480M rows) | **1–2 month slice** (`fact_trips` for SQL indexing benchmarks) |
| **Storage Optimization** | Partitioning (`year_month`), `OPTIMIZE`, `ZORDER BY` | B-Tree `CREATE INDEX` + `EXPLAIN (ANALYZE, BUFFERS)` |

---

## 2. Table Specifications

### A. Dimension Tables (`dim_*`)

#### 1. `dim_zone` — Role-Playing Location Dimension (Type 1)
* **Source**: `silver_taxi_zones` (from NYC TLC `taxi_zone_lookup.csv`)
* **Grain / PK**: 1 row per NYC TLC taxi zone (`zone_id`)
* **Rows**: 265
* **Characteristics**:
  * **Role-playing dimension**: Referenced twice by `fact_trips` (`pu_zone_id` for pickup, `do_zone_id` for dropoff) to avoid duplicating lookup tables.
  * Tiny size (< 20 KB) $\rightarrow$ always broadcast-joined in Spark.
  * Used directly by the NYC Map App UI to map zone IDs to human-readable Borough/Zone names.

| Column | Type | Description |
| :--- | :--- | :--- |
| `zone_id` | `INT` | **PK**. NYC TLC LocationID (`1`–`265`). |
| `borough` | `STRING` | Borough name (`Manhattan`, `Queens`, `Brooklyn`, `Bronx`, `Staten Island`, `EWR`). |
| `zone_name` | `STRING` | Neighborhood / landmark name (e.g., `JFK Airport`, `Gramercy`). |
| `service_zone` | `STRING` | TLC service category (`Yellow Zone`, `Boro Zone`, `Airports`, `EWR`). |

---

#### 2. `dim_company` — Rideshare Platform Dimension (Type 1)
* **Source**: Static reference mapping of TLC HVFHV license codes
* **Grain / PK**: 1 row per HVFHV license (`company_key`)
* **Rows**: 4
* **Characteristics**: Translates opaque TLC license codes (`HV0002`–`HV0005`) into brand names for BI reporting.

| Column | Type | Description |
| :--- | :--- | :--- |
| `company_key` | `STRING` | **PK**. TLC HVFHV license number (`HV0002`, `HV0003`, `HV0004`, `HV0005`). |
| `company_name` | `STRING` | Brand name (`Juno`, `Uber`, `Via`, `Lyft`). |

---

#### 3. `dim_date` — Full Calendar Dimension (Type 1)
* **Source**: Generated calendar sequence (`2023-01-01` through `2027-12-31`)
* **Grain / PK**: 1 row per calendar day (`date_key`)
* **Rows**: 1,826 (5 full years)
* **Characteristics**:
  * Extended through **2027-12-31** (and back to 2023-01-01) so pickups within **2023–2027** (including partial-month builds and near-term streaming events) never produce `NULL` date joins.
  * Precomputes weekday/weekend flags to avoid expensive date functions over 480M fact rows.

| Column | Type | Description |
| :--- | :--- | :--- |
| `date_key` | `INT` | **PK**. Smart integer key in `yyyyMMdd` format (e.g., `20241101`). |
| `full_date` | `DATE` | Calendar date (`2024-11-01`). |
| `year` | `INT` | Calendar year (`2023`–`2027`). |
| `month` | `INT` | Month number (`1`–`12`). |
| `day` | `INT` | Day of month (`1`–`31`). |
| `day_of_week` | `INT` | Spark day-of-week (`1` = Sunday .. `7` = Saturday). |
| `day_name` | `STRING` | Full weekday name (`Monday` .. `Sunday`). |
| `is_weekend` | `BOOLEAN` | `true` for Saturday (`7`) and Sunday (`1`), else `false`. |
| `year_month` | `STRING` | Month label (`yyyy-MM`), useful for monthly rollups. |

---

#### 4. `dim_rider` — Rider Profile Dimension (Type 1)
* **Source**: `silver_riders`
* **Grain / PK**: 1 row per unique rider (`rider_id`)
* **Rows**: 10,000,000
* **Characteristics**:
  * **Large dimension (~149 MB compressed Parquet)**: Too large to casually broadcast without heavy driver memory—which is why `fact_trips` $\bowtie$ `dim_rider` on `rider_id` is the primary **Join Skew** showcase (20 corporate `business` accounts generate ~8% of all trips).
  * Type 1 (current attributes only; no historical rider snapshots in upstream data).

| Column | Type | Description |
| :--- | :--- | :--- |
| `rider_id` | `STRING` | **PK**. Unique rider identifier (e.g., `R00000001`). |
| `signup_date` | `DATE` | Account creation date. |
| `home_zone_id` | `INT` | Rider's primary NYC taxi zone ID. |
| `membership_tier` | `STRING` | Subscription level (`none`, `plus`, `premium`). |
| `preferred_company` | `STRING` | Most frequently used HVFHV license code. |
| `account_type` | `STRING` | Account category (`personal` vs. `business`). |

---

#### 5. `dim_driver` — Driver History Dimension (**SCD Type 2**)
* **Source**: `silver_drivers_scd2`
* **Grain / PK**: 1 row per driver attribute version (`driver_sk`)
* **Rows**: ~206,374 (120,000 drivers + 86,374 tracked changes)
* **Characteristics**:
  * Tracks historical changes to `vehicle_type` and `driver_tier` (the two attributes mutated by the generator; `hvfhs_license_num` stays fixed) so past trips reflect the vehicle/tier the driver actually had **at pickup time**.
  * Uses deterministic surrogate key `driver_sk = xxhash64(driver_id, valid_from_ts)` so full rebuilds never shift keys.
  * Follows the exact rubric SCD Type 2 column names: `valid_from_ts`, `valid_to_ts`, `is_current`.

| Column | Type | Description |
| :--- | :--- | :--- |
| `driver_sk` | `BIGINT` | **PK (Surrogate Key)**. Deterministic `xxhash64(driver_id, valid_from_ts)`. |
| `driver_id` | `STRING` | Natural business key (e.g., `D00000001`). Multiple rows per driver across history. |
| `hvfhs_license_num` | `STRING` | Platform license for this driver. |
| `vehicle_type` | `STRING` | Vehicle class during this interval (`sedan`, `suv`, `ev`). |
| `driver_tier` | `STRING` | Driver tier during this interval (`standard`, `gold`, `platinum`). |
| `onboard_date` | `DATE` | Initial driver onboarding date. |
| `valid_from_ts` | `TIMESTAMP` | Inclusive start of this version's validity (`pickup_datetime >= valid_from_ts`). |
| `valid_to_ts` | `TIMESTAMP` | Exclusive end of validity (`9999-12-31 23:59:59` for current row). |
| `is_current` | `BOOLEAN` | `true` for the single active version per `driver_id`. |

---

### B. Fact Table & One Big Table (OBT)

#### 6. `fact_trips` — Core Trip Event Fact Table
* **Source**: `silver_trips` joined point-in-time with `dim_driver`
* **Grain / PK**: 1 row = 1 deduplicated trip (`trip_id`)
* **Partitioning**: `year_month` (`yyyy-MM`)
* **Z-Order / Indexes**: Delta `ZORDER BY (driver_id, pu_zone_id)`; Postgres B-Tree indexes on `(driver_id)` and `(pu_zone_id, pickup_datetime)`.
* **Characteristics**:
  * **Point-in-time SCD2 join**: Matches `t.driver_id = d.driver_id AND t.pickup_datetime >= d.valid_from_ts AND t.pickup_datetime < d.valid_to_ts`.
  * **Degenerate `driver_id`**: Kept alongside `driver_sk` so queries filtering by `driver_id` avoid joining `dim_driver` and benefit directly from `ZORDER BY`.
  * **Map-App & ML-ready derived columns**: Includes `pickup_hour` (`0–23`), `request_to_pickup_sec` (0% null across Uber and Lyft, unlike TLC's `on_scene_datetime` which is ~99.7% null on Lyft and kept only in Silver), `avg_speed_mph` (traffic indicator), and `total_rider_fare` (total trip price excluding optional tip).

| Column Group | Columns & Types | Purpose |
| :--- | :--- | :--- |
| **Keys & Partition** | `trip_id` (`STRING`), `year_month` (`STRING`), `date_key` (`INT`), `rider_id` (`STRING`), `driver_sk` (`BIGINT`), `driver_id` (`STRING`), `company_key` (`STRING`), `pu_zone_id` (`INT`), `do_zone_id` (`INT`) | Primary key, partition key, and foreign keys to all 5 dimensions. |
| **Timestamps & Time** | `request_datetime`, `pickup_datetime`, `dropoff_datetime` (`TIMESTAMP`), `pickup_hour` (`INT`), `request_to_pickup_sec` (`BIGINT`) | Lifecycle timestamps, hour-of-day (`0..23`), and non-negative wait time (`pickup - request`). |
| **Trip & Traffic Metrics** | `trip_miles` (`DOUBLE`), `trip_time` (`DOUBLE`), `avg_speed_mph` (`DOUBLE`) | Distance, duration (seconds), and speed (`trip_miles / (trip_time / 3600)`). |
| **Financial Measures** | `base_passenger_fare`, `tolls`, `bcf`, `sales_tax`, `congestion_surcharge`, `airport_fee`, `cbd_congestion_fee`, `total_rider_fare`, `tips`, `driver_pay` (`DOUBLE`) | Full fare breakdown + `total_rider_fare` (sum of all rider charges before tips). |
| **Flags** | `shared_request_flag`, `shared_match_flag`, `wav_request_flag`, `wav_match_flag`, `access_a_ride_flag` (`STRING`) | Shared ride, wheelchair-accessible, and paratransit flags (`Y`/`N`/null). |

---

#### 7. `obt_trips` — One Big Table (Denormalized Analytical & ML Table)
* **Source**: `fact_trips` pre-joined with `dim_rider`, `dim_driver`, `dim_zone` (PU & DO), `dim_company`, `dim_date`
* **Grain / PK**: 1 row = 1 trip (`trip_id`)
* **Partitioning**: `year_month` (`yyyy-MM`)
* **Characteristics**:
  * **Zero-join consumption**: Contains all `fact_trips` columns (~32) plus 15 flattened dimension attributes (~47 columns total).
  * **Ideal for ML training & ad-hoc Spark SQL**: Data scientists and DP3 feature pipelines read `obt_trips` directly without repeating the expensive `fact_trips` $\bowtie$ `dim_rider` shuffle.
  * Columnar Parquet dictionary encoding compresses repeated strings (`company_name`, `pu_borough`, `vehicle_type`) with minimal storage overhead.

**Additional Denormalized Columns (on top of `fact_trips`)**:
* From `dim_rider`: `membership_tier`, `account_type`, `rider_home_zone_id`, `rider_signup_date`
* From `dim_driver`: `vehicle_type`, `driver_tier`, `driver_version_from_ts`
* From `dim_zone` (Pickup): `pu_zone_name`, `pu_borough`
* From `dim_zone` (Dropoff): `do_zone_name`, `do_borough`
* From `dim_company`: `company_name`
* From `dim_date`: `day_of_week`, `day_name`, `is_weekend`

---

### C. Gold BI Data Marts (`mart_*`)

#### 8. `mart_daily_zone_revenue`
* **Grain**: `(trip_date, date_key, pu_zone_id, pu_zone_name, pu_borough, company_name)`
* **Columns**: `trips`, `total_base_fare`, `total_rider_fare`, `total_tips`, `total_driver_pay`, `avg_trip_miles`, `avg_trip_time_sec`, `avg_request_to_pickup_sec`, `avg_speed_mph` (distance-weighted `SUM(trip_miles) / (SUM(trip_time) / 3600)`).
* **Use Case**: Daily operations dashboard comparing pickup zone demand, revenue, wait times, and traffic speeds by company.

#### 9. `mart_driver_monthly`
* **Grain**: `(driver_id, year_month)`
* **Columns**: `trips`, `total_miles`, `total_driver_pay`, `total_tips`, `avg_pay_per_trip`.
* **Use Case**: Driver earnings leaderboard and payout reconciliation (computed directly from `fact_trips`).

#### 10. `mart_rider_segment_monthly`
* **Grain**: `(year_month, membership_tier, account_type)`
* **Columns**: `active_riders`, `trips`, `total_fare`, `avg_fare`.
* **Use Case**: Executive breakdown of `business` vs. `personal` usage and subscription tier spend.

---

## 3. How to Query This Data

### A. Querying Delta Lake via PySpark / Spark SQL (Full Scale)

#### 1. Star Schema Query: Average Wait Time & Fare by Borough and Driver Tier (Historical SCD2)
```sql
SELECT
    d.driver_tier,
    z.borough        AS pickup_borough,
    c.company_name,
    COUNT(*)                                   AS trips,
    ROUND(AVG(f.request_to_pickup_sec), 1)     AS avg_wait_sec,
    ROUND(AVG(f.total_rider_fare), 2)          AS avg_total_fare
FROM delta.`s3a://gold-test/fact_trips` f
JOIN delta.`s3a://gold-test/dim_driver` d
  ON f.driver_sk = d.driver_sk
JOIN delta.`s3a://gold-test/dim_zone` z
  ON f.pu_zone_id = z.zone_id
JOIN delta.`s3a://gold-test/dim_company` c
  ON f.company_key = c.company_key
WHERE f.year_month = '2024-11'
GROUP BY d.driver_tier, z.borough, c.company_name
ORDER BY trips DESC;
```

#### 2. Map App ML Training Extract from `obt_trips` (Zero Joins Needed)
Pulls exact features + targets (`request_to_pickup_sec`, `trip_time`, `avg_speed_mph`, `total_rider_fare`) for an Origin $\rightarrow$ Destination prediction model:
```python
train_df = (
    spark.read.format("delta")
    .load("s3a://gold-test/obt_trips")
    .filter("year_month IN ('2024-11', '2024-12', '2025-01')")
    .select(
        "pu_zone_id", "do_zone_id", "company_key",
        "pickup_hour", "day_of_week", "is_weekend",
        "pu_borough", "do_borough",
        # Targets for Map App estimation:
        "request_to_pickup_sec", "trip_time", "trip_miles",
        "avg_speed_mph", "total_rider_fare",
    )
)
```

---

### B. Querying PostgreSQL (`rideshare_db`, schema `gold`) for BI & App APIs

#### 1. Map App Baseline Lookup: Historical Route Estimate (Zone A $\rightarrow$ Zone B by Hour)
```sql
SELECT
    pu_zone_id,
    do_zone_id,
    pickup_hour,
    COUNT(*)                                          AS sample_trips,
    ROUND(AVG(request_to_pickup_sec)::numeric, 0)     AS est_wait_sec,
    ROUND(AVG(trip_time)::numeric, 0)                 AS est_trip_sec,
    ROUND(AVG(avg_speed_mph)::numeric, 1)             AS est_speed_mph,
    ROUND(AVG(total_rider_fare)::numeric, 2)          AS est_total_fare
FROM gold.fact_trips
WHERE pu_zone_id = 107
  AND do_zone_id = 132
  AND pickup_hour = 17
GROUP BY pu_zone_id, do_zone_id, pickup_hour;
```

#### 2. Dashboard Mart Query: Top 10 Revenue Pickup Zones on Weekends
```sql
SELECT
    m.pu_zone_name,
    m.pu_borough,
    m.company_name,
    SUM(m.trips)                                      AS weekend_trips,
    ROUND(SUM(m.total_base_fare)::numeric, 2)         AS total_fare,
    ROUND(AVG(m.avg_request_to_pickup_sec)::numeric, 1) AS avg_wait_sec
FROM gold.mart_daily_zone_revenue m
JOIN gold.dim_date d ON m.date_key = d.date_key
WHERE d.is_weekend = true
GROUP BY m.pu_zone_name, m.pu_borough, m.company_name
ORDER BY total_fare DESC
LIMIT 10;
```

---

## 4. Design Trade-offs & How Streaming Plugs In

* **Dual Storage (`fact_trips` + `obt_trips`)**: Keeping both tables duplicates trip rows in Gold MinIO storage (~2× Gold size), so it trades extra object storage for zero-join ML ergonomics alongside a clean normalized Star Schema.
* **Large `dim_rider` (10M rows)**: Unlike classic small broadcast dimensions, joining `dim_rider` to build `obt_trips` requires a distributed shuffle and is sensitive to the 20 corporate `business` accounts skew.
* **Streaming Isolation**: Upcoming Flink streaming jobs will write real-time 15-minute traffic/demand window features into separate **`feat_*`** tables (Delta offline store with `event_timestamp` and `created`) and **Redis** (online store)—never directly into `fact_trips` or `obt_trips`—while reading `dim_zone` and `dim_company` as static lookups.
