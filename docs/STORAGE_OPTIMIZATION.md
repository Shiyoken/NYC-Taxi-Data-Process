# Data Storage Optimization (Lakehouse & Data Warehouse)

We optimize storage in **both** serving layers using the right technique for each engine:
1. **Lakehouse (Delta Lake on MinIO):** Monthly Partitioning + `OPTIMIZE` (small-file compaction) + `ZORDER BY`.
2. **Data Warehouse (PostgreSQL):** B-Tree `CREATE INDEX` verified with `EXPLAIN (ANALYZE, BUFFERS)`.

---

## 1. Lakehouse Optimization: Partitioning, Compaction & Z-Ordering (`spark_jobs/silver_optimize.py`)

### Optimization Code
```python
spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(64 * 1024 * 1024))
spark.sql(f"OPTIMIZE delta.`{table_path}` WHERE year_month = '{month}' ZORDER BY (driver_id, PULocationID)")
```
- **Partitioning (`year_month`):** Prunes irrelevant months at the folder level.
- **Compaction (`OPTIMIZE`):** Merges small Parquet files into ~64 MB files.
- **Z-Ordering (`ZORDER BY (driver_id, PULocationID)`):** Co-locates related rows so Delta `_delta_log` `min/max` statistics skip files that don't match the filter.

### Before vs. After Results (`s3a://silver/silver_trips`, partition `2024-11`, Spark App `app-20261206142914-0000`)

| Metric | Before | After | Change |
| :--- | :---: | :---: | :--- |
| Total table files (`silver_trips`) | `250` | **`227`** | **-23 files** |
| Total table size (MB) | `8,967.11` | **`8,879.90`** | **-87.21 MB** |
| Selective lookup (`driver_id` + `PULocationID`) | `0.296s` | **`0.088s`** | **3.4× faster** |
| Control full-month aggregation | `0.294s` | `0.485s` | No skipping expected (scans 100% of rows) |

![Delta Storage Optimize Spark History](images/storage/delta_zorder_spark_ui.png)
*Spark History Server (`app-20261206142914-0000`, `DP2_Silver_Storage_Optimize`, 9.3 min) completing `OPTIMIZE ... ZORDER BY (driver_id, PULocationID)` on `s3a://silver/silver_trips`.*

---

## 2. Data Warehouse Optimization: PostgreSQL B-Tree Indexing (`benchmarks/benchmark_postgres_index.py`)

### Problem
In PostgreSQL (`rideshare_db.gold.fact_trips`, `19,987,533` rows, `6,911 MB`), selective queries on `driver_id`, `(pu_zone_id, do_zone_id, pickup_hour)`, and `(pu_zone_id, pickup_datetime)` forced full `Seq Scan`s reading **740,279 disk buffers** (~55–69 seconds per query).

### Optimization Code
```sql
CREATE INDEX idx_bench_fact_driver     ON gold.fact_trips (driver_id);
CREATE INDEX idx_bench_fact_route_hour ON gold.fact_trips (pu_zone_id, do_zone_id, pickup_hour);
CREATE INDEX idx_bench_fact_zone_time  ON gold.fact_trips (pu_zone_id, pickup_datetime);
CREATE INDEX idx_bench_mart_driver     ON gold.mart_driver_monthly (driver_id);
```

### Before vs. After Results (`EXPLAIN (ANALYZE, BUFFERS)`, Median of 5 Runs)

| Query | Before (`Seq Scan`) | After (B-Tree Index) | Speed-up |
| :--- | :--- | :--- | :---: |
| **Q1:** Driver lookup (`fact_trips`) | `55,160.14 ms` (`740,279` buffers) | **`0.81 ms`** (`820` buffers, `Bitmap Heap Scan`) | **68,268×** |
| **Q2:** Map-App route + hour (`fact_trips`) | `62,844.32 ms` (`740,279` buffers) | **`1.70 ms`** (`3,907` buffers, `Index Scan`) | **36,924×** |
| **Q3:** Zone + 1-day window (`fact_trips`) | `69,383.47 ms` (`740,279` buffers) | **`5.09 ms`** (`5,569` buffers, `Bitmap Heap Scan`) | **13,634×** |
| **Q4:** Driver lookup (`mart_driver_monthly`) | `814.02 ms` (`6,535` buffers) | **`0.05 ms`** (`8` buffers, `Bitmap Heap Scan`) | **>16,000×** |
| **Q5 (Control):** Full-table agg (`fact_trips`) | `79,187.12 ms` (`740,293` buffers) | `72,235.88 ms` (`740,293` buffers, `Seq Scan`) | **1.1×** *(expected)* |

![PostgreSQL Index EXPLAIN ANALYZE](images/storage/postgres_index_explain.png)
*PostgreSQL `EXPLAIN (ANALYZE, BUFFERS)` confirming `Bitmap Index Scan on idx_bench_fact_driver` reading only `820` shared buffers (`53.4 ms`, down from `55,160 ms` and `740,279` buffers).*
