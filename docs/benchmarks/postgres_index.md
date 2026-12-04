# PostgreSQL Indexing Benchmark

Target: `rideshare_db.gold.fact_trips` (**19,987,533 rows**, **6911 MB** total). Median of 3 runs, `EXPLAIN (ANALYZE, BUFFERS)`, `jit = off`.
Parameters: `driver_id = 'D00024966'`, route `76 -> 76` at `pickup_hour = 7`, day `2024-11-11`.

| Query | Before (Scan / ms / Buffers) | After (Scan / ms / Buffers) | Speed-up |
| :--- | :--- | :--- | :---: |
| Q1 driver lookup (fact) | Seq Scan / 71418.64 ms / 740,279 | Index Scan / 0.80 ms / 817 | **89497.0x** |
| Q2 Map-App route + hour (fact) | Seq Scan / 69499.06 ms / 740,279 | Index Scan / 2.46 ms / 3,899 | **28240.2x** |
| Q3 zone + 1-day window (fact) | Seq Scan / 71505.87 ms / 740,279 | Bitmap Heap Scan / 7.75 ms / 5,561 | **9221.8x** |
| Q4 driver lookup (mart) | Seq Scan / 5.04 ms / 1,307 | Index Scan / 0.08 ms / 4 | **64.6x** |
| Q5 CONTROL: full-table agg (fact) | Seq Scan / 80429.56 ms / 740,293 | Seq Scan / 77849.52 ms / 740,293 | **1.0x** |

| Index | Size | % of Fact Heap | Build Time |
| :--- | :---: | :---: | :---: |
| `idx_bench_fact_driver` | 138 MB | 2.4% | 229.74s |
| `idx_bench_fact_route_hour` | 158 MB | 2.7% | 215.27s |
| `idx_bench_fact_zone_time` | 592 MB | 10.2% | 260.22s |
| `idx_bench_mart_driver` | 3568 kB | 0.1% | 1.10s |

**Takeaway:** B-Tree indexes convert selective queries from full `Seq Scan`s into `Index Scan` / `Bitmap Heap Scan`s (cutting buffer reads and latency dramatically), while the full-table aggregate control (`Q5`) stays a `Seq Scan` because reading 100% of rows gains nothing from an index.
