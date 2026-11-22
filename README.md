# HVFHV data generator (split version)

Generates the "department export" from real TLC HVFHV seed files: trips as CSV, riders and driver snapshots as Parquet,
with skew, duplicates and schema evolution injected. The generator writes FILES only; Postgres is loaded by a separate step.

```
src/config.py            connection settings (environment variables)
src/storage.py           same code for a local folder or MinIO (s3://bucket)
scripts/download_seed.py downloads the seed months + taxi_zone_lookup.csv
generator/cfg.py         Cfg (every data-problem knob) and tier presets: tiny, S, M, L
generator/population.py  World: riders, drivers, who takes which trip; writes riders + driver snapshots
generator/trips.py       trip_id, schema versions, duplicate injection, one month of CSV output
generator/run_generator.py  CLI, stats report
loaders/load_source_db.py   riders + driver snapshots -> PostgreSQL (upsert, one month at a time)
tests/                   make_fake_seed.py, validate.py
```

## Run (from the project root)

```bash
pip install pyarrow numpy requests tqdm psycopg2-binary pandas

# 1. seed (dev: two months)
python scripts/download_seed.py --start 2024-12 --end 2025-01 --out data/seed

# 2. generate (dev: capped rows, local folder)
python -m generator.run_generator --preset S --months 2024-12 2025-01 --seed-dir data/seed --out data/dept-source --max-rows-per-month 2000000

#    final: full range straight into MinIO (bucket is created if missing)
python -m generator.run_generator --preset L --start 2024-01 --end 2025-12 --seed-dir data/seed --out s3://dept-source

# 3. source database (drivers are upserted, load months in order)
python -m loaders.load_source_db --source data/dept-source --riders --snapshot initial
python -m loaders.load_source_db --source data/dept-source --snapshot 2025-01

# 4. self-test without real data
python tests/make_fake_seed.py
python -m generator.run_generator --preset tiny --months 2024-12 2025-01 2025-07 --seed-dir data/seed_fake --out out_local
python -m tests.validate --out out_local --determinism "--preset tiny --months 2024-12 2025-01 2025-07 --seed-dir data/seed_fake --out out_local"
```

Notes:
- `--max-rows-per-month N` keeps a seeded random sample of about N rows per month (not the first N), so a seed file sorted by company or date still gives a representative dev dataset.
- `tests/validate.py` loops row by row in Python: use it on the `tiny` preset or a capped dev run, not on the full range (do those checks in Spark).
- If your own `src/config.py` lacks `MINIO_SECURE`, that is fine (it defaults to false); it only needs the other MINIO_* and PG_* names.

Outputs under `--out`: `trips/year_month=YYYY-MM/*.csv`, `riders/riders.parquet`, `drivers/drivers_snapshot_*.parquet`,
and `_truth/` (duplicate logs, driver changes, `stats_report.json`, `config_used.json`). `_truth/` is for documentation and
validation only; the pipeline must not read it.

Schema versions: v1 before `--v2-start` (2025-01), v2 = real `cbd_congestion_fee` from the seed, v3 from `--v3-start`
(2025-07) = synthetic rename (`tips` -> `tip_amount`), decimal `trip_time`, dropped `access_a_ride_flag`.
If your month range ends before 2025-07, move `--v3-start` earlier or you lose the synthetic changes.


# Data Generator: Team Guide

## 1. What this module is for

The real NYC TLC data (HVFHV, i.e. Uber/Lyft trips) has **no rider IDs, no driver IDs, and no data problems**. Our assignment needs a *data generator* that produces data with known problems (skew, duplicates, schema evolution) so the platform can prove it handles them.

So this module does one job:

> Take the real monthly TLC files (the **seed**), add synthetic riders, drivers and trip IDs, inject problems on purpose, and write the result as an **export from "another department"**. The Bronze ingestion pipeline (DP1) then pulls from that export.

```
TLC website ──download_seed.py──► data/seed/*.parquet          (real data, ~0.5 GB per month)
                                        │
                              run_generator.py
                                        ▼
                         data/dept-source/  (or MinIO bucket)   ← "the other department's export"
                           ├─ trips/       CSV files, one folder per month
                           ├─ riders/      Parquet
                           ├─ drivers/     Parquet snapshots, one per month
                           └─ _truth/      answer keys (NOT for the pipeline)
                                        │
                  load_source_db.py (optional)            DP1: Airflow + Spark
                                        ▼                       ▼
                         Postgres source_db            MinIO bronze (Delta)
```

## 2. Folder structure

```
nyc-hvfhv-platform/
├── scripts/
│   └── download_seed.py        Downloads the real TLC files. Safe to re-run; repairs broken downloads.
├── generator/
│   ├── cfg.py                  ALL settings for data problems (duplicate rate, skew, schema-change months)
│   ├── population.py           The invented riders and drivers + who takes which trip
│   ├── trips.py                trip_id, schema versions, duplicates, writes one month of CSV
│   └── run_generator.py        The command you run (the entry point)
├── loaders/
│   └── load_source_db.py       Optional: copies riders and drivers into PostgreSQL (source_db)
├── src/
│   ├── config.py               Connection settings (MinIO, Postgres) from environment variables
│   └── storage.py              Lets the same code write to a local folder OR MinIO
├── tests/
│   ├── make_fake_seed.py       Makes small fake seed files so you can test without real data
│   └── validate.py             Checks that generated output obeys the rules (small runs only)
└── data/                       Created at runtime. NOT in git.
    ├── seed/                   Real TLC files (fhvhv_tripdata_YYYY-MM.parquet, taxi_zone_lookup.csv, manifest.json)
    └── dept-source/            The generator's output (see section 3)
```

**Rule of thumb:** only `generator/cfg.py` should be edited to change *what* the data looks like. The other files are machinery.

## 3. What the generator produces

```
dept-source/
├── trips/year_month=2025-01/
│   ├── part-0000.csv ...           Trips (one file per ~1M rows), same header inside a month
│   └── redelivery-0000.csv         Duplicates that were "re-sent" later
├── riders/riders.parquet           One row per rider (fixed for all months)
├── drivers/
│   ├── drivers_snapshot_initial.parquet    State before the first month
│   └── drivers_snapshot_YYYY-MM.parquet    State at the end of each month
└── _truth/                         Answer keys for documentation and validation ONLY
    ├── duplicates_YYYY-MM.parquet  Which trip_ids were duplicated, where, and how
    ├── driver_changes.parquet      Every driver attribute change and when it happened
    ├── stats_report.json           Skew, duplicate rate, cardinality, volume (copy these into the report)
    └── config_used.json            Exact settings of this run
```

**The pipeline must never read `_truth/`.** It is the answer key. Use it only to check that your Spark/Flink jobs found what was injected (for example, "we removed 2.02% duplicates; the truth log says 2.02%").

### IDs

| ID | Format | Notes |
|---|---|---|
| `trip_id` | UUID v4, e.g. `92b495d8-8691-49af-91a2-d467490e3d13` | Unique per trip. A duplicate repeats the **same** `trip_id`, so use it for deduplication. |
| `rider_id` | `R` + 8 digits, e.g. `R00043464` | Stable key. Does not encode any attribute. |
| `driver_id` | `D` + 8 digits, e.g. `D00000961` | Stable key. Attributes change over time (see SCD2 below). |

### The injected problems (what DP1/DP2/Flink must handle)

| Problem | What it looks like | Default | Where to check it |
|---|---|---|---|
| **Skew** | ~20 *business* accounts (`riders.account_type = 'business'`) take about 8% of all trips, so a few `rider_id` values are huge | `hot_share = 0.08` | `rider_top1_share`, `rider_top10_share` in `stats_report.json` |
| **Duplicates** | ~2% of rows appear twice with identical content. 70% sit in the same file, 30% in `redelivery-0000.csv` | `dup_rate = 0.02` | `duplicates_*.parquet`, `duplicate_rate` |
| **Schema evolution** | The CSV header changes by month (table below) | months in `cfg.py` | `schema_versions` in the report |
| **Slowly changing dimension** | About 3% of drivers change `vehicle_type` or `driver_tier` each month | `driver_change_rate = 0.03` | `driver_changes.parquet`, `expected_dim_driver_scd2_rows` |

### Schema versions (default settings)

| Version | Months | Header change |
|---|---|---|
| v1 | 2024-01 to 2024-12 | Baseline columns |
| v2 | 2025-01 to 2025-06 | Adds `cbd_congestion_fee` (this one is **real**, it comes from TLC) |
| v3 | 2025-07 onward | `tips` renamed to `tip_amount`; `trip_time` now has decimals (`1030.0`); `access_a_ride_flag` dropped (this one is **synthetic**) |

**Gotcha for the Spark developers (not yet tested on Spark):** Spark's CSV reader with `header=true` takes the column names from the *first* file it sees. If you read all months in one call, columns may be misaligned. Read each schema version separately and combine with `unionByName(allowMissingColumns=True)`. Also, the `trip_time` type change breaks an integer-only schema, and the `tips` rename needs a `coalesce(tips, tip_amount)`.

**Business rules the data obeys:**

- The real pickup zone, fare, distance and times are never changed. Only IDs are added.
- A driver always works for the company of the trip (`hvfhs_license_num`).
- About 70% of non-business trips start in the rider's home zone.
- All rider sign-up dates and driver onboarding dates are before the first trip.

## 4. How to use it

All commands run from the project root. First install: `pip install pyarrow numpy requests tqdm psycopg2-binary pandas`.

### Step 0. Seed files

You already have `fhvhv_tripdata_2024-01.parquet` to `2025-12` (24 months). Put them in `data/seed/`. Check them with:

```bash
python scripts/download_seed.py --start 2024-01 --end 2025-12 --out data/seed
```

Existing valid files are skipped, and `manifest.json` is written (rows, size, and columns added or removed per month).

### Step 1. Development run (small, fast)

```bash
python -m generator.run_generator --preset S \
  --months 2024-12 2025-01 --seed-dir data/seed --out data/dept-source \
  --max-rows-per-month 2000000
```

`--max-rows-per-month` keeps a random sample of about that many rows per month. Use it for all development work.

### Step 2. Full run (about 100 GB, do it once)

```bash
python -m generator.run_generator --preset L \
  --start 2024-01 --end 2025-12 --seed-dir data/seed --out s3://dept-source
```

- `--out s3://dept-source` writes straight into MinIO (set `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` first). A local path works too.
- The expected size is roughly 100 to 130 GB of CSV, but this is an **estimate**. Measure on one real month first and read `trips_csv_gb` in the report afterwards.
- Make sure the output folder or MinIO data folder is on the **D: drive**, not C:.

### Step 3. Source database (optional, for the SCD2 demo)

```bash
python -m loaders.load_source_db --source data/dept-source --riders --snapshot initial
python -m loaders.load_source_db --source data/dept-source --snapshot 2024-01
python -m loaders.load_source_db --source data/dept-source --snapshot 2024-02   # one month at a time, in order
```

Each month reports how many drivers changed. Load months **in order**, otherwise `dbt snapshot` will not see the history. `--dry-run` only reads the files.

### Step 4. Check the output (small runs only)

```bash
python -m tests.validate --out data/dept-source
```

It loops row by row in Python, so it is meant for `tiny` or capped dev runs. For the full dataset, do the same checks in Spark.

### Self-test without any real data

```bash
python tests/make_fake_seed.py
python -m generator.run_generator --preset tiny --months 2024-12 2025-01 2025-07 --seed-dir data/seed_fake --out out_local
python -m tests.validate --out out_local
```

## 5. Settings you can change (`generator/cfg.py` or command-line flags)

| Setting | Flag | Default | Meaning |
|---|---|---|---|
| `preset` | `--preset` | `S` | Population size: `tiny`, `S` (1M riders), `M` (3M), `L` (10M) |
| `dup_rate` | `--dup-rate` | 0.02 | Share of trips that get duplicated |
| `hot_share` | `--hot-share` | 0.08 | Share of trips taken by business accounts (the skew) |
| `n_hot_riders` | `--n-hot-riders` | 20 | Number of business accounts |
| `v2_start`, `v3_start` | `--v2-start`, `--v3-start` | 2025-01, 2025-07 | Months where the schema changes |
| `seed` | `--seed` | 42 | Random seed. Same seed and settings produce identical files |
| `max_rows_per_month` | `--max-rows-per-month` | none | Dev shortcut: sample about N rows per month |

If you shorten the month range so it ends before `v3_start`, the synthetic schema change disappears. Move `--v3-start` earlier in that case.

## 6. What each teammate should care about

| Role | Read this | Ignore this |
|---|---|---|
| **Bronze / DP1 (Spark ingestion)** | Section 3 (layout, schema versions, the CSV header gotcha), IDs, duplicates | `population.py`, `trips.py` |
| **Silver / DP2 (dedup, skew, SCD2)** | Duplicates (`trip_id`), skew (`rider_id`), driver snapshots | the internals of `World` |
| **Streaming (Flink)** | Not built yet (see section 8) | everything offline |
| **Documentation / report** | `_truth/stats_report.json`, `config_used.json`, this guide | the code |
| **Anyone changing data problems** | `cfg.py` only | the rest |

## 7. Team conventions

- **Do not share the 100 GB.** Same seed and same settings give identical files, so teammates can regenerate the same data. Commit `config_used.json` (or the command you ran) with the report.
- **Do not commit `data/`.** Add it to `.gitignore`.
- **Do not read `_truth/` in pipeline code.** Only use it to verify results.
- **Build and debug on the small run** (Step 1). Only the final evidence runs (Spark UI, Flink UI) need the full data.
- **Environment variables, not hard-coded passwords:** `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `PG_HOST`, `PG_PORT`, `PG_DB`, `PG_USER`, `PG_PASSWORD`.

## 8. Known limits and open decisions

- **Not built yet:** the *streaming* generator (replays a month into Kafka with late events and duplicates). It will reuse the same riders and drivers.
- **Hold out one month for streaming.** The stream should replay a month the offline data does not contain. Either download 2026-01, or exclude `2025-12` from the offline run (23 months is still about 100 GB).
- **Untested at scale:** the generator has been tested on small fake data and a local Postgres/S3 emulator. It has not run on real TLC files yet, so time one real month before the full run.
- **Estimates:** file sizes, row counts and run time above are estimates until measured on real data.

## 9. Glossary

| Term | Meaning |
|---|---|
| **Seed** | The real TLC monthly Parquet file the generator starts from |
| **Department export** | The generator's output, pretending to be data owned by another team |
| **Bronze / Silver / Gold** | Layers of the lakehouse (raw, cleaned, modeled) |
| **Truth log** | Files recording exactly what the generator injected |
| **Snapshot** | The full list of drivers as they were at the end of a month |
| **SCD2** | Slowly Changing Dimension type 2: keeping every historical version of a driver with valid-from and valid-to dates |
| **Business account** | A rider (`account_type = 'business'`) that books many trips, creating skew |
| **Hot key** | A key value (here a `rider_id`) that holds a disproportionate share of rows |