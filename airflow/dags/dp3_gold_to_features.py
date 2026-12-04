"""DP3: Gold -> Feast-ready offline feature tables (feat_*) + PostgreSQL DWH serving load."""
from __future__ import annotations
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

from common_config import DEFAULT_ARGS, FEATURES_DATASET, GOLD_DATASET, publish_dataset, spark_task

MONTHS_EXPR = "{{ dag_run.conf.get('months', var.value.target_months) }}"
GOLD= "{{ dag_run.conf.get('gold_bucket', var.value.gold_bucket) }}"
FEATURES= "{{ dag_run.conf.get('features_bucket', var.value.features_bucket) }}"
PG_FACT_MONTHS_EXPR = "{{ dag_run.conf.get('pg_fact_months', var.value.pg_fact_months) }}"

with DAG(
    dag_id="dp3_gold_to_features",
    schedule=[GOLD_DATASET],
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
    tags=["dp3", "features", "postgres"],
) as dag:
    build_offline_features = spark_task(
        "build_offline_features",
        "gold_to_offline_features.py",
        ["--gold", GOLD, "--features", FEATURES, "--months", MONTHS_EXPR],
    )
    validate_dp3 = spark_task(
        "validate_dp3",
        "validate_dp3.py",
        ["--features", FEATURES],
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
    )

    (
        build_offline_features
        >> validate_dp3
        >> load_gold_to_postgres
        >> publish_dataset(FEATURES_DATASET, "publish_features")
    )

# Why there is "append_env"
# - parent process (airflow-scheduler) - Start when the container boots & holds `PATH`, `PYTHONPATH` from Dockerfile.airflow & docker-compose.yml
# - child process (bash inside `BashOperator`) - default: append_env=False -> tellin that the child only need env passed inside BashOperator
# => Error => so need to turn it `True` => child process knows PATH + PYTHON PATH