# DP1 Runbook: dept-source -> Bronze (baseline)

DP1 is the first data-platform pipeline: it pulls the generator's department export out of MinIO and writes the **Bronze** layer
(Delta tables on MinIO). This is the **baseline** version: simple on purpose, so that the later optimisation steps
(skew, schema evolution, dedup, compaction) have a measured "before".

## 1. What runs where

```
MinIO dept-source-test ──► Airflow DAG dp1_raw_to_bronze ──► MinIO bronze-test
                           ingest_dimensions → ingest_trips → validate_bronze
                           (each task = spark-submit; driver in the airflow-scheduler container, executors on spark-worker)
```

| Bucket | Meaning |
|---|---|
| `dept-source-test` / `bronze-test` | **Test pair.** The DAG uses these by default, so a careless trigger cannot ingest 100 GB. |
| `dept-source` / `bronze` | Full dataset pair. Use only for the final run. |
| `silver`, `gold` | Later pipelines (DP2, DP3) |
| `spark-logs` | Spark event logs, read by the history server (Spark UI of finished jobs) |

## 2. Start the stack

```bash
cp .env.example .env            # then edit the passwords and generate AIRFLOW_FERNET_KEY (command is in the file)
docker compose up -d            # MinIO + Postgres, creates the buckets
docker compose --profile batch up -d --build     # Spark (master, worker, history server) + Airflow; first build downloads Spark and the jars
```

| UI | URL |
|---|---|
| Airflow | http://localhost:8080 (user/password from `.env`) |
| MinIO console | http://localhost:9001 |
| Spark master | http://localhost:8082 |
| Spark history (finished jobs) | http://localhost:18080 |
| Spark application UI (while a job runs) | http://localhost:4040 |

Record the image sizes right after the first build: `docker images` (this is the "after" for the multi-stage Dockerfile;
`docker/Dockerfile.spark-naive` is the "before").

## 3. Put the test data into MinIO

Your test export (for example `dept-source-test`) must be the **complete export folder** (`trips/`, `riders/`, `drivers/`, `_truth/`).

**Include at least one month of every schema version.** A set like 2024-11 to 2025-02 only has v1 and v2, so the column rename
(`tips` -> `tip_amount`), the decimal `trip_time` and the dropped `access_a_ride_flag` are never exercised. Add a month from 2025-07 or later
(months do not need to be contiguous), for example 2024-12, 2025-01, 2025-07.

```bash
# from the host (the venv with pyarrow); MinIO is published on localhost:9000
set MINIO_ENDPOINT=localhost:9000        # PowerShell: $env:MINIO_ENDPOINT="localhost:9000"
set MINIO_ACCESS_KEY=<MINIO_ROOT_USER>   set MINIO_SECRET_KEY=<MINIO_ROOT_PASSWORD>
python scripts/upload_to_minio.py --src D:/path/to/dept-source-test --dest s3://dept-source-test
```

## 4. Run DP1

Airflow UI > `dp1_raw_to_bronze` > Trigger (use *Trigger DAG w/ config* for options):

| Config | Effect |
|---|---|
| `{}` | test buckets, all months found |
| `{"months": "2024-12,2025-01,2025-07"}` | only these months |
| `{"source": "s3a://dept-source", "bronze": "s3a://bronze"}` | the FULL dataset (final run only) |

Or from the command line: `docker compose exec airflow-scheduler airflow dags trigger dp1_raw_to_bronze`.

## 5. What Bronze contains

| Table (under `s3a://bronze*/`) | Content |
|---|---|
| `raw_trips` | Partitioned by `year_month`. All source columns plus `_source_file`, `_ingested_at`, `_schema_hash`. Columns added by schema drift are nullable in older months. Renames are **not** merged here (`tips` and `tip_amount` both exist); silver unifies them. |
| `raw_riders` | One row per rider |
| `raw_driver_snapshots` | Every monthly snapshot, `_snapshot` = `initial` or `YYYY-MM` (the input for SCD2 in DP2) |
| `ingestion_log` | One row per dataset/partition per run: rows, columns, schema hash, **added and removed columns vs the previous month**, seconds |
| `validation_results` | Output of the validate stage |

The validate stage compares Bronze with the **source files** (row count per month, months present, no null keys, dimension counts).
It never reads `_truth/`. Comparing with the generator's answer key is a separate, manual tool:

```bash
docker compose exec airflow-scheduler spark-submit --master local[2] /opt/spark_jobs/verify_bronze_against_truth.py \
  --source s3a://dept-source-test --bronze s3a://bronze-test --format delta
```
(It needs the MinIO variables, which the container already has.) It prints, per month, the injected duplicates versus the duplicates found in Bronze.

## 6. Baseline weaknesses (this is the "before" for the optimisation rows)

1. `inferSchema=true` makes Spark read each month's CSVs **twice**. Fix later: an explicit schema per schema version.
2. `trip_time` is cast to double for all months. Without it the Delta append fails at the first month whose type differs
   (run the job with `--no-normalize-types` on a set that includes a v3 month to capture that failure as evidence).
3. Bronze keeps both `tips` and `tip_amount`; the rename is only resolved in silver.
4. No compaction or file-size control (many small Delta files), default shuffle settings, default parallelism.
5. Re-running a month is a delete followed by an append (two commits, so a crash in between leaves the month empty; just re-run it).
6. Month headers are assumed identical within a month (true for the generator).

**Capture the evidence now, before optimising:** Spark history UI screenshots (stages, task time distribution, input size) and the
`ingestion_log` timings for the baseline run, on the test data and later on the full data.

## 7. What was and was not tested

| Tested | Not tested (check on your machine) |
|---|---|
| The Spark logic on local Spark 3.5.3: Bronze content for all three schema versions, row counts, drift log, validation, truth comparison, idempotent re-run, a deliberate failure (`tests/test_dp1_local.py`, 15 checks, Parquet fallback) | **Delta writes** (the Delta jars could not be downloaded where this was developed): `DELETE FROM delta.`...``, `mergeSchema` append |
| The Compose file structure (service references, ports, variables) and the upload script against an S3 emulator | **`docker compose build` and `up`**, the Spark cluster networking (driver in the scheduler container), the Airflow DAG run end to end, the history server |
| | Real MinIO and real TLC data |

If the first run fails, the likeliest places are: a jar download URL in `docker/Dockerfile`, the driver reachability (`spark.driver.host` / ports 7078 and 7079),
or a Delta schema merge. Send the log of the failing task.