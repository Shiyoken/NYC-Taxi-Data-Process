"""DP0: Department export -> Bronze Delta tables, then validated and registered in DataHub."""
from __future__ import annotations

from datetime import datetime
from airflow import DAG

from common_config import (
    BRONZE_DATASET,
    DEFAULT_ARGS,
    datahub_datasets,
    emit_datahub_task,
    publish_dataset,
    spark_task,
)

MONTHS_EXPR = "{{ dag_run.conf.get('months', var.value.target_months) }}"
SOURCE = "{{ dag_run.conf.get('source_bucket', var.value.source_bucket) }}"
BRONZE = "{{ dag_run.conf.get('bronze_bucket', var.value.bronze_bucket) }}"
REPORT_PATH = "/tmp/spark-events/validation_bronze.json"

SOURCE_TABLES = [
    ("s3", "dept_source.trips_csv"),
    ("s3", "dept_source.riders_parquet"),
    ("s3", "dept_source.driver_snapshots_parquet"),
    ("s3", "dept_source.taxi_zone_lookup_csv"),
]

BRONZE_TABLES = [
    ("delta-lake", "bronze.raw_trips"),
    ("delta-lake", "bronze.raw_riders"),
    ("delta-lake", "bronze.raw_driver_snapshots"),
    ("delta-lake", "bronze.raw_taxi_zones"),
]

with DAG(
    dag_id="dp0_raw_to_bronze",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
    tags=["dp0", "bronze", "datahub"],
) as dag:
    ingest_bronze = spark_task(
        "ingest_bronze",
        "raw_to_bronze.py",
        ["--source", SOURCE, "--target", BRONZE, "--months", MONTHS_EXPR],
        inlets=datahub_datasets(SOURCE_TABLES),
        outlets=datahub_datasets(BRONZE_TABLES),
    )
    validate_bronze = spark_task(
        "validate_bronze",
        "validate_bronze.py",
        ["--source", SOURCE, "--bronze", BRONZE, "--months", MONTHS_EXPR, "--report-path", REPORT_PATH],
        inlets=datahub_datasets(BRONZE_TABLES),
    )
    emit_datahub_bronze = emit_datahub_task("bronze", REPORT_PATH)

    ingest_bronze >> validate_bronze >> emit_datahub_bronze >> publish_dataset(BRONZE_DATASET, "publish_bronze")
