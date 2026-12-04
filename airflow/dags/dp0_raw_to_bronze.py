"""DP0: Department export -> Bronze Delta tables, then reconciled and published."""
from __future__ import annotations
from datetime import datetime
from airflow import DAG

from common_config import BRONZE_DATASET, DEFAULT_ARGS, publish_dataset, spark_task

MONTHS_EXPR = "{{ dag_run.conf.get('months', var.value.target_months) }}"
SOURCE = "{{ dag_run.conf.get('source_bucket', var.value.source_bucket) }}"
BRONZE= "{{ dag_run.conf.get('bronze_bucket', var.value.bronze_bucket) }}"

with DAG(
    dag_id="dp0_raw_to_bronze",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
    tags=["dp0", "bronze"],
) as dag:
    ingest_bronze = spark_task(
        "ingest_bronze",
        "raw_to_bronze.py",
        ["--source", SOURCE, "--target", BRONZE, "--months", MONTHS_EXPR],
    )
    validate_bronze = spark_task(
        "validate_bronze",
        "validate_bronze.py",
        ["--source", SOURCE, "--bronze", BRONZE, "--months", MONTHS_EXPR],
    )

    ingest_bronze >> validate_bronze >> publish_dataset(BRONZE_DATASET, "publish_bronze")
