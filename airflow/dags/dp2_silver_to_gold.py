"""DP2: Silver -> Gold Star Schema, OBT, and BI Marts, then validated and published."""
from __future__ import annotations
from datetime import datetime
from airflow import DAG

from common_config import DEFAULT_ARGS, GOLD_DATASET, SILVER_DATASET, publish_dataset, spark_task

MONTHS_EXPR = "{{ dag_run.conf.get('months', var.value.target_months) }}"
SILVER= "{{ dag_run.conf.get('silver_bucket', var.value.silver_bucket) }}"
GOLD= "{{ dag_run.conf.get('gold_bucket', var.value.gold_bucket) }}"

with DAG(
    dag_id="dp2_silver_to_gold",
    schedule=[SILVER_DATASET],
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
    tags=["dp2", "gold"],
) as dag:
    silver_to_gold = spark_task(
        "silver_to_gold",
        "silver_to_gold.py",
        ["--silver", SILVER, "--gold", GOLD, "--months", MONTHS_EXPR, "--tables", "all"],
    )
    validate_gold = spark_task(
        "validate_gold",
        "validate_gold.py",
        ["--silver", SILVER, "--gold", GOLD, "--months", MONTHS_EXPR],
    )

    silver_to_gold >> validate_gold >> publish_dataset(GOLD_DATASET, "publish_gold")
