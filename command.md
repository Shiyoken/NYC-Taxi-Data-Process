# Generator & Pipeline Command Reference

A quick reference guide for running the data generator, database loaders, validation tests, and configuration settings in single-line commands suitable for any shell (PowerShell, Bash, or CMD).

---

## 1. Step 1: Development Run (Small & Fast)

Run with capped rows to quickly sample data during development:

```bash
python -m generator.run_generator --preset S --months 2024-12 2025-01 --seed-dir data/seed --out data/dept-source --max-rows-per-month 2000000
```

> **Note**: `--max-rows-per-month` keeps a seeded random sample of about that many rows per month (rather than the first N rows, ensuring representative data across days and companies). Use this for all development and local iterations.

---

## 2. Step 2: Full Run (~100 GB Production / Rubric Target)

Run across the complete 24-month range directly into MinIO S3 lakehouse storage (or local path):

```bash
python -m generator.run_generator --preset L --start 2024-01 --end 2025-12 --seed-dir data/seed --out s3://dept-source --write-delay-ms 300
```

### Resume an Interrupted Run (if interrupted by crash, network or battery)
If an upload or generation run gets interrupted, run the exact same command and append `--resume`:

```bash
python -m generator.run_generator --preset L --start 2024-01 --end 2025-12 --seed-dir data/seed --out s3://dept-source --write-delay-ms 300 --resume
```

> **Notes on Resume**:
> - `--resume` skips all months that were completely written and only regenerates the interrupted month onwards.
> - Always pass the **same** month range and settings as the original run: `run_manifest.json` verifies this to ensure deterministic consistency across dimensions.
> - Operational flags like `--write-delay-ms` and `--write-retries` can be safely changed when resuming to adjust network throttling.
> - A fresh run without `--resume` clears old markers automatically.

---

## 3. Step 3: Source Database (Riders & SCD2 Drivers Demo)

Simulate the source department's relational database in PostgreSQL:

```bash
python -m loaders.load_source_db --source data/dept-source --riders --snapshot initial
python -m loaders.load_source_db --source data/dept-source --snapshot 2024-01
python -m loaders.load_source_db --source data/dept-source --snapshot 2024-02
```

> **Notes**:
> - Each snapshot reports how many drivers changed.
> - Load snapshots sequentially in order so downstream tools (e.g., dbt snapshot / SCD Type 2 tracking) capture historical state transitions accurately.
> - Pass `--dry-run` to inspect files and record counts without altering the database.

---

## 4. Step 4: Validate Output (Small & Dev Runs Only)

Run sanity checks on output schema versioning, UUID v4 format, duplicates, and referential integrity:

```bash
python -m tests.validate --out data/dept-source
```

> **Note**: This script evaluates records in Python row-by-row. It is designed for `tiny` or row-capped dev runs. For full 100 GB datasets, execute equivalent validation rules using Spark jobs.

---

## 5. Self-Test Without Real Data

Run a fast, fully reproducible synthetic self-test end-to-end without requiring TLC seed downloads:

```bash
python tests/make_fake_seed.py
python -m generator.run_generator --preset tiny --months 2024-12 2025-01 2025-07 --seed-dir data/seed_fake --out out_local
python -m tests.validate --out out_local
python -m tests.test_resume --target out_resume_test
```

---

## 6. Configurable Settings Reference

You can configure these parameters directly via command-line flags or edit [generator/cfg.py](generator/cfg.py):

| Setting | CLI Flag | Default | Description |
| :--- | :--- | :--- | :--- |
| `preset` | `--preset` | `S` | Population scale: `tiny`, `S` (1M riders), `M` (3M), `L` (10M) |
| `resume` | `--resume` | `False` | Resume interrupted run, skipping already completed months |
| `dup_rate` | `--dup-rate` | `0.02` | Proportion of trips duplicated (2% duplicate rate) |
| `hot_share` | `--hot-share` | `0.08` | Proportion of trips taken by business accounts (simulates skew) |
| `n_hot_riders`| `--n-hot-riders` | `20` | Number of business/hot rider accounts |
| `v2_start` | `--v2-start` | `2025-01` | Start month for Schema v2 (`cbd_congestion_fee` introduced) |
| `v3_start` | `--v3-start` | `2025-07` | Start month for Schema v3 (`tip_amount`, decimal `trip_time`, dropped `access_a_ride_flag`) |
| `seed` | `--seed` | `42` | Random seed for deterministic generation |
| `max_rows_per_month` | `--max-rows-per-month` | `None` | Dev shortcut: random sample of ~N rows per month |
| `write_delay_ms` | `--write-delay-ms` | `0` | Delay in ms between batch writes (use 200-500 to avoid MinIO 503 SlowDown) |
| `write_retries` | `--write-retries` | `5` | Retry attempts with exponential backoff on transient 503 SlowDown |

> **Important**: If you select a month range ending before `v3_start` (e.g., only 2024), the synthetic schema change will not trigger. Adjust `--v3-start` earlier to test schema evolution across shorter ranges.
