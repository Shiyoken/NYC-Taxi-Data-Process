"""Shared Airflow constants, Datasets, and SparkSubmitOperator factory for DP0-DP3."""
from __future__ import annotations
from datetime import timedelta

from airflow.datasets import Dataset
from airflow.decorators import task
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

BRONZE_DATASET = Dataset("lakehouse://bronze")
SILVER_DATASET = Dataset("lakehouse://silver")
GOLD_DATASET = Dataset("lakehouse://gold")
FEATURES_DATASET = Dataset("lakehouse://features")

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

SPARK_MINIO_ENV = {
    "MINIO_ENDPOINT": "{{ conn.minio_s3.extra_dejson.endpoint_url }}",
    "MINIO_ACCESS_KEY": "{{ conn.minio_s3.login }}",
    "MINIO_SECRET_KEY": "{{ conn.minio_s3.password }}",
}

SPARK_DRIVER_CONF = {
    "spark.driver.host": "airflow-scheduler",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.driver.memory": "{{ var.value.spark_driver_memory }}",
    "spark.executor.memory": "{{ var.value.spark_executor_memory }}",
    "spark.eventLog.enabled": "true",
    "spark.eventLog.dir": "file:///tmp/spark-events",
}


def spark_task(task_id: str, script: str, args: list[str]) -> SparkSubmitOperator:
    """Creates a SparkSubmitOperator running client-mode against Spark Master via spark_pool."""
    return SparkSubmitOperator(
        task_id=task_id,
        conn_id="spark_nyc",
        name=task_id,
        application="{{ var.value.spark_jobs_dir }}/" + script,
        application_args=args,
        env_vars=SPARK_MINIO_ENV,
        conf=SPARK_DRIVER_CONF,
        pool="spark_pool",
        verbose=True,
    )

def publish_dataset(dataset: Dataset, task_id: str):
    """Emits an Airflow Dataset event after validation passes to trigger downstream DAGs."""
    @task(task_id=task_id, outlets=[dataset])
    def _emit() -> str:
        return dataset.uri

    return _emit()
# Tells Airflow that this layer finished building + passed validation => next DAG can run
# Dataset Event -> a timestamped note in the meta DB => Task: ~an event object
# dp2_silver_gold depends on [SILVER_DATASET] => so this _emit => return the [SILVER_DATASET] => Announcing that dp1_bronze_silver is done => can run next DAG