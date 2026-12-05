"""DP1: Bronze -> Silver (deduplication, schema unification, SCD Type 2), validated and registered in DataHub."""
from __future__ import annotations

from datetime import datetime
from airflow import DAG

from common_config import (
    BRONZE_DATASET,
    DEFAULT_ARGS,
    SILVER_DATASET,
    datahub_datasets,
    emit_datahub_task,
    publish_dataset,
    spark_task,
)

MONTHS_EXPR = "{{ dag_run.conf.get('months', var.value.target_months) }}"
BRONZE = "{{ dag_run.conf.get('bronze_bucket', var.value.bronze_bucket) }}"
SILVER = "{{ dag_run.conf.get('silver_bucket', var.value.silver_bucket) }}"
REPORT_PATH = "/tmp/spark-events/validation_silver.json"

BRONZE_TABLES = [
    ("delta-lake", "bronze.raw_trips"),
    ("delta-lake", "bronze.raw_riders"),
    ("delta-lake", "bronze.raw_driver_snapshots"),
    ("delta-lake", "bronze.raw_taxi_zones"),
]

SILVER_TABLES = [
    ("delta-lake", "silver.silver_trips"),
    ("delta-lake", "silver.silver_riders"),
    ("delta-lake", "silver.silver_drivers_scd2"),
    ("delta-lake", "silver.silver_taxi_zones"),
]

with DAG(
    dag_id="dp1_bronze_to_silver",
    schedule=[BRONZE_DATASET],
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
    tags=["dp1", "silver", "datahub"],
) as dag:
    bronze_to_silver = spark_task(
        "bronze_to_silver",
        "bronze_to_silver.py",
        ["--bronze", BRONZE, "--silver", SILVER, "--months", MONTHS_EXPR],
        inlets=datahub_datasets(BRONZE_TABLES),
        outlets=datahub_datasets(SILVER_TABLES),
    )
    validate_silver = spark_task(
        "validate_silver",
        "validate_silver.py",
        ["--bronze", BRONZE, "--silver", SILVER, "--months", MONTHS_EXPR, "--report-path", REPORT_PATH],
        inlets=datahub_datasets(SILVER_TABLES),
    )
    emit_datahub_silver = emit_datahub_task("silver", REPORT_PATH)

    bronze_to_silver >> validate_silver >> emit_datahub_silver >> publish_dataset(SILVER_DATASET, "publish_silver")
