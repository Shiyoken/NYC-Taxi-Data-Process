# Data Generator (Offline & Online Data Simulation)

## 1. How We Simulate Offline Data

We start from real **NYC TLC High-Volume For-Hire Vehicle (HVFHV)** trip data ([NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)), downloaded via [`scripts/download_seed.py`](../scripts/download_seed.py) from **`2024-01` to `2025-12` (24 months)**.

### Data Generation Workflow

```text
NYC TLC Website (2024-01 .. 2025-12)
        │
        ▼
scripts/download_seed.py  ──►  data/seed/*.parquet + taxi_zone_lookup.csv
        │
        ├── (Batch: 24 months) ──► generator/run_generator.py
        │                          (builds synthetic riders/drivers population + injects skew, dups, schema drift)
        │                                 │
        │                                 ▼
        │                          MinIO: s3://dept-source (128.56 GB)
        │                            ├─ trips/      (CSV, 24 monthly partitions)
        │                            ├─ riders/     (Parquet)
        │                            ├─ drivers/    (Parquet monthly snapshots)
        │                            ├─ reference/  (taxi_zone_lookup.csv)
        │                            └─ _truth/     (stats_report.json, answer keys — never read by pipelines)
        │
        └── (Online: 2025-09)  ──► generator/stream_producer.py
                                   (injects 1.5% duplicate retries + 8% late/expired events)
                                          │
                                          ▼
                                   Kafka: trips_raw_events
```

Because the raw TLC Parquet files are already clean and have **no `trip_id`, no `rider_id`, and no `driver_id`**, our generator uses a fixed random seed (`seed = 42`, preset `L`) to build a synthetic population (`10,000,000` riders and `120,000` drivers), inject realistic data problems, and export the files to **MinIO (`s3://dept-source`)** to simulate data coming from another department:

- **Total Volume:** **128.56 GB** of CSV (`492,721,754` total rows = `483,060,132` unique trips + `9,661,622` duplicates across 24 months).
  - *Local Storage Strategy:* Processing all 24 months across Bronze + Silver + Gold locally would require ~330+ GB and bloat PC storage. Therefore, we keep the full **128.56 GB** export in `s3://dept-source`, run our batch pipelines (`dp0`–`dp3`) on a representative **5-month slice (`2024-11, 2024-12, 2025-01, 2025-02, 2025-08` — ~102M rows covering all 3 schema eras v1/v2/v3)**, and hold out **`2025-09`** for online streaming simulation into Kafka.
- **Data Skew (`rider_id`):**
  - 20 corporate `business` accounts generate ~8% of all trips (`hot_share = 0.08`).
  - **Top 1 rider:** `2.22%` of all trips (~10.7M rows on a single key).
  - **Top 10 riders:** `6.51%` of all trips (~31.4M rows).
- **Schema Evolution (`v1` → `v2` → `v3`):**
  - **v1 (`2024-01` – `2024-12`):** Baseline columns (`tips`, integer `trip_time`, `access_a_ride_flag`, no `cbd_congestion_fee`).
  - **v2 (`2025-01` – `2025-06`):** Adds `cbd_congestion_fee` (real TLC schema change).
  - **v3 (`2025-07` – `2025-12`):** Renames `tips` → `tip_amount`, changes `trip_time` from integer to decimal (`1030.0`), and drops `access_a_ride_flag`.
- **Duplicate Rate:**
  - **Rate:** `2.00%` (`9,661,622` duplicate rows repeating the exact same `trip_id`).
  - **In-file duplicates (70%):** Placed inside the same `part-*.csv` file.
  - **Cross-file duplicates (30%):** Written to a separate `redelivery-0000.csv` file to simulate late batch re-sends.
- **Slowly Changing Drivers:**
  - ~3% of drivers change `vehicle_type` or `driver_tier` each month (`86,374` total changes → `206,374` expected SCD Type 2 rows).

### High-Cardinality & Skew Ratios (`trips` — 492,721,754 total rows)

| Column | Unique Values | Unique / Total Ratio | Skew / Cardinality Characteristic |
| :--- | :---: | :---: | :--- |
| `trip_id` (UUID v4) | `483,060,132` | **98.04%** *(100% after dedup)* | Very high cardinality (primary key, uniform distribution) |
| **`rider_id`** | `9,996,504` | **2.03%** | **HEAVILY SKEWED** — 20 business accounts take ~8%; **top 1 = 2.22%** (~10.7M rows), **top 10 = 6.51%** (~31.4M rows) |
| `driver_id` | `115,000` | **0.023%** | Medium cardinality, balanced (max single driver share = `0.0085%`) |
| `PULocationID` / `DOLocationID` | `265` | **< 0.0001%** | Low cardinality (natural geographic skew toward Midtown & airports) |

![Generated Dataset Statistics Report](images/generator/stats_report_json.png)
*Excerpt from `_truth/stats_report.json` confirming 483.06M unique trips, 2.00% duplicate rate, rider skew (`top1 = 2.22%`, `top10 = 6.51%`), and 128.56 GB CSV volume.*

---

## 2. Final Generated Tables (`s3://dept-source`)

### 1. `trips` (`trips/year_month=YYYY-MM/part-*.csv` & `redelivery-0000.csv`)
- **Format / Size:** CSV, 24 monthly partitions, `128.56 GB`, `492,721,754` rows.

| Column | Type | Characteristic / Notes |
| :--- | :--- | :--- |
| `trip_id` | `STRING` (UUID v4) | Primary key; repeated in **2.00%** duplicate rows |
| **`rider_id`** | `STRING` (`R` + 8 digits) | Foreign key to `riders`; **HEAVILY SKEWED** (20 business accounts = ~8%, top 1 = **2.22%**, top 10 = **6.51%**) |
| `driver_id` | `STRING` (`D` + 8 digits) | Foreign key to `drivers` (balanced, max single share = `0.0085%`) |
| `hvfhs_license_num` | `STRING` | Platform code (`HV0002`–`HV0005`, e.g., Uber/Lyft) |
| `dispatching_base_num`, `originating_base_num` | `STRING` | TLC base license identifiers |
| `PULocationID`, `DOLocationID` | `INT` | Pickup & dropoff NYC taxi zone IDs (`1`–`265`, naturally concentrated in Manhattan & airports) |
| `request_datetime`, `on_scene_datetime`, `pickup_datetime`, `dropoff_datetime` | `TIMESTAMP` | Trip lifecycle timestamps (`on_scene_datetime` mostly null on Lyft) |
| `trip_miles` | `DOUBLE` | Trip distance in miles |
| `trip_time` | `INT` → `DOUBLE` | Duration in seconds (changes to decimal float in **v3**) |
| `base_passenger_fare`, `tolls`, `bcf`, `sales_tax`, `congestion_surcharge`, `airport_fee`, `driver_pay` | `DOUBLE` | Fare and payout components |
| `cbd_congestion_fee` | `DOUBLE` | Added in **v2** (`2025-01+`); missing in v1 |
| `tips` / `tip_amount` | `DOUBLE` | Named `tips` in v1/v2; renamed to `tip_amount` in **v3** (`2025-07+`) |
| `shared_request_flag`, `shared_match_flag`, `wav_request_flag`, `wav_match_flag` | `STRING` (`Y`/`N`) | Shared ride & wheelchair-accessible vehicle flags |
| `access_a_ride_flag` | `STRING` | Present in v1/v2; dropped in **v3** (`2025-07+`) |

### 2. `riders` (`riders/riders.parquet`)
- **Format / Size:** Parquet, `10,000,000` rows (~149 MB).

| Column | Type | Characteristic / Notes |
| :--- | :--- | :--- |
| **`rider_id`** | `STRING` | Primary key (`R00000001`–`R10000000`); join key driving **heavy join skew** with `trips` |
| `signup_date` | `DATE` | Account creation date (before first trip) |
| `home_zone_id` | `INT` | Primary NYC zone (~70% of personal trips start here) |
| `membership_tier` | `STRING` | `none`, `plus`, or `premium` |
| `preferred_company` | `STRING` | Most frequently used HVFHV license |
| **`account_type`** | `STRING` | `personal` vs. **20 `business` hot accounts** responsible for ~8% of total platform volume |

### 3. `drivers` (`drivers/drivers_snapshot_initial.parquet` & `drivers_snapshot_YYYY-MM.parquet`)
- **Format / Size:** Parquet, 25 snapshots (`initial` + 24 months, `120,000` drivers/snapshot = `3,000,000` rows).

| Column | Type | Characteristic / Notes |
| :--- | :--- | :--- |
| `driver_id` | `STRING` | Natural key (`D00000001`–`D00120000`) |
| `hvfhs_license_num` | `STRING` | Fixed platform license per driver |
| `vehicle_type` | `STRING` | `sedan`, `suv`, or `ev` (mutates ~3%/month → SCD2) |
| `driver_tier` | `STRING` | `standard`, `gold`, or `platinum` (mutates ~3%/month → SCD2) |
| `onboard_date` | `DATE` | Initial driver onboarding date |
| `updated_at` | `TIMESTAMP` | Snapshot effective timestamp |

### 4. `taxi_zone_lookup` (`reference/taxi_zone_lookup.csv`)
- **Format / Size:** CSV, `265` rows.

| Column | Type | Characteristic / Notes |
| :--- | :--- | :--- |
| `LocationID` | `INT` | Primary key (`1`–`265`) |
| `Borough` | `STRING` | NYC borough (`Manhattan`, `Queens`, `Brooklyn`, `Bronx`, `Staten Island`, `EWR`) |
| `Zone` | `STRING` | Neighborhood or airport name |
| `service_zone` | `STRING` | TLC service category (`Yellow Zone`, `Boro Zone`, `Airports`, `EWR`) |

---

## 3. How We Simulate Online (Streaming) Data

[`generator/stream_producer.py`](../generator/stream_producer.py) replays held-out `2025-09` trips as live JSON **Trip Events** into Kafka topic `trips_raw_events` (keyed by `trip_id`, 3 partitions) at compressed replay speed (`--speed 120–180`), saving ground truth to `data/stream/_truth/stream_stats.json`:

| Streaming Problem | Configuration | Measured on 3,000-Trip Replay (`seed=42`) |
| :--- | :--- | :--- |
| **Late Arrivals (Recoverable)** | `late_rate = 8%` (65% delayed **3–12 min** past window end) | **128** recoverable late events |
| **Expired Events (Too Late)** | `late_rate = 8%` (35% delayed **18–24 min** past window end) | **43** expired events (routed to `trips_late_dlq`) |
| **Duplicate Retries** | `dup_rate = 1.5%`, re-emitted **2–30s** later with same `trip_id` | **35** duplicates (`3,035` total Kafka messages) |
