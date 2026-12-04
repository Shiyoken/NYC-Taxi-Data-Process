### Delta Storage Optimization (`OPTIMIZE` + `ZORDER BY`) — Benchmark Results

**Target:** `s3a://silver-test/silver_trips` (partition `year_month = '2024-11'`, 19,987,533 rows)  
**Command:** `OPTIMIZE delta.`s3a://silver-test/silver_trips` WHERE year_month = '2024-11' ZORDER BY (driver_id, PULocationID)`  
**Config:** `spark.databricks.delta.optimize.maxFileSize = 64 MB`  
**Spark History Server App:** `app-20261201035505-0000` (`DP2_Silver_Storage_Optimize`, total run: 287.5s; `OPTIMIZE` stage: 203.8s)

#### 1. Storage Layout (Before vs. After)

| Metric | Before | After | Change |
| :--- | :---: | :---: | :--- |
| Total table files (`silver_trips`, all partitions) | 267 | 228 | -39 files |
| Total table size (`silver_trips`, all partitions) | 8,980.60 MB | 8,883.35 MB | -97.25 MB |
| `2024-11` partition file count | 67 | 28 | **-58.2% files** |
| `2024-11` partition size (Spark SQL scan) | 1,794.8 MiB | 1,697.6 MiB | **-97.2 MiB** (better Parquet compression) |

#### 2. Query Scan Metrics (Spark History Server — Cold MinIO Read)

| Query | Metric | Before (`SQL 9` / `SQL 15`) | After (`SQL 35` / `SQL 41`) | Improvement |
| :--- | :--- | :---: | :---: | :--- |
| **Selective Lookup** (`driver_id` + `PULocationID`) | **Files Read** | 67 / 67 | **3 / 28** | **89.3% files skipped** (95.5% fewer files read) |
| | **Data Read** | 1,794.8 MiB | **184.2 MiB** | **9.7× less I/O** (-89.7%) |
| | **Rows Scanned** | 19,987,533 | **663,570** | **96.7% fewer rows** |
| | **Query Duration** | 6.37s | **0.72s** | **8.9× faster** |
| **Control: Full-Month Aggregation** | **Files Read** | 67 / 67 | 28 / 28 | -58.2% files (no skipping expected) |
| | **Data Read** | 1,794.8 MiB | 1,697.6 MiB | -5.4% I/O |
| | **Query Duration** | 2.37s | **1.81s** | **1.3× faster** (compaction gain) |

*(Warm-cache median timings across 3 repeat runs in the same Spark session: selective lookup `0.171s -> 0.089s`; full-month control `0.119s -> 0.196s`.)*

#### 3. Key Takeaways
1. **Z-Ordering enables file skipping:** Co-locating `(driver_id, PULocationID)` tightened per-file `min/max` stats in `_delta_log`, cutting selective scan I/O from **1,794.8 MiB (67 files) down to 184.2 MiB (3 files)**—an **8.9×** cold-read speedup.
2. **Compaction helps full aggregations:** The control full-month aggregation still reads 100% of rows in `2024-11`, so Z-Ordering provides no skipping there, but compacting `67 -> 28` files still sped up the full scan from **2.37s to 1.81s**.
3. **Write-time trade-off:** `OPTIMIZE ... ZORDER BY` took **203.8s** to rewrite the 1.7 GiB partition, confirming it should run periodically (e.g., after batch loads) rather than on every micro-batch.