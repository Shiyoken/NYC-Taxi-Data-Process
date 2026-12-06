# PostgreSQL Indexing Benchmark

Target: `rideshare_db.gold.fact_trips` (**19,987,533 rows**, **6911 MB** total). Median of 5 runs, `EXPLAIN (ANALYZE, BUFFERS)`, `jit = off`.
Parameters: `driver_id = 'D00024966'`, route `76 -> 76` at `pickup_hour = 7`, day `2024-11-11`.

| Query | Before (Scan / ms / Buffers) | After (Scan / ms / Buffers) | Speed-up |
| :--- | :--- | :--- | :---: |
| Q1 driver lookup (fact) | Seq Scan / 55160.14 ms / 740,279 | Bitmap Heap Scan / 0.81 ms / 820 | **68267.5x** |
| Q2 Map-App route + hour (fact) | Seq Scan / 62844.32 ms / 740,279 | Index Scan / 1.70 ms / 3,907 | **36923.8x** |
| Q3 zone + 1-day window (fact) | Seq Scan / 69383.47 ms / 740,279 | Bitmap Heap Scan / 5.09 ms / 5,569 | **13634.0x** |
| Q4 driver lookup (mart) | Seq Scan / 814.02 ms / 6,535 | Bitmap Heap Scan / 0.05 ms / 8 | **after < 0.05 ms** |
| Q5 CONTROL: full-table agg (fact) | Seq Scan / 79187.12 ms / 740,293 | Seq Scan / 72235.88 ms / 740,293 | **1.1x** |

| Index | Size | % of Fact Heap | Build Time |
| :--- | :---: | :---: | :---: |
| `idx_bench_fact_driver` | 138 MB | 2.4% | 162.72s |
| `idx_bench_fact_route_hour` | 158 MB | 2.7% | 156.77s |
| `idx_bench_fact_zone_time` | 592 MB | 10.2% | 177.20s |
| `idx_bench_mart_driver` | 7600 kB | 0.1% | 2.77s |

**Takeaway:** B-Tree indexes convert selective queries from full `Seq Scan`s into `Index Scan` / `Bitmap Heap Scan`s (cutting buffer reads and latency dramatically), while the full-table aggregate control (`Q5`) stays a `Seq Scan` because reading 100% of rows gains nothing from an index.
