"""DP3: Gold -> Offline feature tables (feat_*) + PostgreSQL DWH serving load + DataHub lineage."""
from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

from common_config import (
    DEFAULT_ARGS,
    FEATURES_DATASET,
    GOLD_DATASET,
    datahub_datasets,
    emit_datahub_task,
    publish_dataset,
    spark_task,
)

MONTHS_EXPR = "{{ dag_run.conf.get('months', var.value.target_months) }}"
GOLD = "{{ dag_run.conf.get('gold_bucket', var.value.gold_bucket) }}"
FEATURES = "{{ dag_run.conf.get('features_bucket', var.value.features_bucket) }}"
PG_FACT_MONTHS_EXPR = "{{ dag_run.conf.get('pg_fact_months', var.value.pg_fact_months) }}"
REPORT_PATH = "/tmp/spark-events/validation_features.json"

FEATURE_INLETS = [("delta-lake", "gold.fact_trips")]
FEATURE_OUTLETS = [
    ("delta-lake", "gold.feat_zone_daily_stats"),
    ("delta-lake", "gold.feat_od_route_stats"),
]

PG_INLETS = [
    ("delta-lake", "gold.dim_zone"),
    ("delta-lake", "gold.dim_company"),
    ("delta-lake", "gold.dim_date"),
    ("delta-lake", "gold.dim_rider"),
    ("delta-lake", "gold.dim_driver"),
    ("delta-lake", "gold.fact_trips"),
    ("delta-lake", "gold.mart_daily_zone_revenue"),
    ("delta-lake", "gold.mart_driver_monthly"),
    ("delta-lake", "gold.mart_rider_segment_monthly"),
]

PG_OUTLETS = [
    ("postgres", "rideshare_db.gold.dim_zone"),
    ("postgres", "rideshare_db.gold.dim_company"),
    ("postgres", "rideshare_db.gold.dim_date"),
    ("postgres", "rideshare_db.gold.dim_rider"),
    ("postgres", "rideshare_db.gold.dim_driver"),
    ("postgres", "rideshare_db.gold.fact_trips"),
    ("postgres", "rideshare_db.gold.mart_daily_zone_revenue"),
    ("postgres", "rideshare_db.gold.mart_driver_monthly"),
    ("postgres", "rideshare_db.gold.mart_rider_segment_monthly"),
]

with DAG(
    dag_id="dp3_gold_to_features",
    schedule=[GOLD_DATASET],
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
    tags=["dp3", "features", "postgres", "datahub"],
) as dag:
    build_offline_features = spark_task(
        "build_offline_features",
        "gold_to_offline_features.py",
        ["--gold", GOLD, "--features", FEATURES, "--months", MONTHS_EXPR],
        inlets=datahub_datasets(FEATURE_INLETS),
        outlets=datahub_datasets(FEATURE_OUTLETS),
    )
    validate_dp3 = spark_task(
        "validate_dp3",
        "validate_dp3.py",
        ["--features", FEATURES, "--report-path", REPORT_PATH],
        inlets=datahub_datasets(FEATURE_OUTLETS),
    )
    load_gold_to_postgres = BashOperator(
        task_id="load_gold_to_postgres",
        bash_command=(
            "cd {{ var.value.project_dir }} && python -m loaders.load_gold_to_postgres "
            f"--gold {GOLD} "
            "--pg-db {{ conn.postgres_dwh.schema }} "
            "--schema {{ var.value.pg_gold_schema }} "
            f"--fact-months {PG_FACT_MONTHS_EXPR}"
        ),
        env={
            "MINIO_ENDPOINT": "{{ conn.minio_s3.extra_dejson.endpoint_url }}",
            "MINIO_ACCESS_KEY": "{{ conn.minio_s3.login }}",
            "MINIO_SECRET_KEY": "{{ conn.minio_s3.password }}",
            "PG_HOST": "{{ conn.postgres_dwh.host }}",
            "PG_PORT": "{{ conn.postgres_dwh.port }}",
            "PG_DB": "{{ conn.postgres_dwh.schema }}",
            "PG_USER": "{{ conn.postgres_dwh.login }}",
            "PG_PASSWORD": "{{ conn.postgres_dwh.password }}",
        },
        append_env=True,
        inlets=datahub_datasets(PG_INLETS),
        outlets=datahub_datasets(PG_OUTLETS),
    )
    emit_datahub_features = emit_datahub_task("features", REPORT_PATH)

    (
        build_offline_features
        >> validate_dp3
        >> load_gold_to_postgres
        >> emit_datahub_features
        >> publish_dataset(FEATURES_DATASET, "publish_features")
    )
