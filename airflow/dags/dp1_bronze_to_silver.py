"""DP1: Bronze -> Silver (deduplication, schema unification, SCD Type 2), then validated and published."""
from __future__ import annotations
from datetime import datetime
from airflow import DAG

from common_config import BRONZE_DATASET, DEFAULT_ARGS, SILVER_DATASET, publish_dataset, spark_task

MONTHS_EXPR = "{{ dag_run.conf.get('months', var.value.target_months) }}"
BRONZE= "{{ dag_run.conf.get('bronze_bucket', var.value.bronze_bucket) }}"
SILVER= "{{ dag_run.conf.get('silver_bucket', var.value.silver_bucket) }}"

with DAG(
    dag_id="dp1_bronze_to_silver",
    schedule=[BRONZE_DATASET],
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
    tags=["dp1", "silver"],
) as dag:
    bronze_to_silver = spark_task(
        "bronze_to_silver",
        "bronze_to_silver.py",
        ["--bronze", BRONZE, "--silver", SILVER, "--months", MONTHS_EXPR],
    )
    validate_silver = spark_task(
        "validate_silver",
        "validate_silver.py",
        ["--bronze", BRONZE, "--silver", SILVER, "--months", MONTHS_EXPR],
    )

    bronze_to_silver >> validate_silver >> publish_dataset(SILVER_DATASET, "publish_silver")
