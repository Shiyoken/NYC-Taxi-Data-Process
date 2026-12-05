"""DP2: Silver -> Gold Star Schema, OBT, and BI Marts, validated and registered in DataHub."""
from __future__ import annotations

from datetime import datetime
from airflow import DAG

from common_config import (
    DEFAULT_ARGS,
    GOLD_DATASET,
    SILVER_DATASET,
    datahub_datasets,
    emit_datahub_task,
    publish_dataset,
    spark_task,
)

MONTHS_EXPR = "{{ dag_run.conf.get('months', var.value.target_months) }}"
SILVER = "{{ dag_run.conf.get('silver_bucket', var.value.silver_bucket) }}"
GOLD = "{{ dag_run.conf.get('gold_bucket', var.value.gold_bucket) }}"
REPORT_PATH = "/tmp/spark-events/validation_gold.json"

SILVER_TABLES = [
    ("delta-lake", "silver.silver_trips"),
    ("delta-lake", "silver.silver_riders"),
    ("delta-lake", "silver.silver_drivers_scd2"),
    ("delta-lake", "silver.silver_taxi_zones"),
]

GOLD_TABLES = [
    ("delta-lake", "gold.dim_zone"),
    ("delta-lake", "gold.dim_company"),
    ("delta-lake", "gold.dim_date"),
    ("delta-lake", "gold.dim_rider"),
    ("delta-lake", "gold.dim_driver"),
    ("delta-lake", "gold.fact_trips"),
    ("delta-lake", "gold.obt_trips"),
    ("delta-lake", "gold.mart_daily_zone_revenue"),
    ("delta-lake", "gold.mart_driver_monthly"),
    ("delta-lake", "gold.mart_rider_segment_monthly"),
]

with DAG(
    dag_id="dp2_silver_to_gold",
    schedule=[SILVER_DATASET],
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
    tags=["dp2", "gold", "datahub"],
) as dag:
    silver_to_gold = spark_task(
        "silver_to_gold",
        "silver_to_gold.py",
        ["--silver", SILVER, "--gold", GOLD, "--months", MONTHS_EXPR, "--tables", "all"],
        inlets=datahub_datasets(SILVER_TABLES),
        outlets=datahub_datasets(GOLD_TABLES),
    )
    validate_gold = spark_task(
        "validate_gold",
        "validate_gold.py",
        ["--silver", SILVER, "--gold", GOLD, "--months", MONTHS_EXPR, "--report-path", REPORT_PATH],
        inlets=datahub_datasets(GOLD_TABLES),
    )
    emit_datahub_gold = emit_datahub_task("gold", REPORT_PATH)

    silver_to_gold >> validate_gold >> emit_datahub_gold >> publish_dataset(GOLD_DATASET, "publish_gold")
