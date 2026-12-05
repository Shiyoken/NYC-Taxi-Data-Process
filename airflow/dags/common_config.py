"""Shared Airflow constants, Datasets, SparkSubmitOperator factory, and DataHub helpers for DP0-DP3."""
from __future__ import annotations

from datetime import timedelta

from airflow.datasets import Dataset
from airflow.decorators import task
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

try:
    from datahub_airflow_plugin.entities import Dataset as DatahubDataset
except ImportError:
    DatahubDataset = None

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


def datahub_datasets(table_specs: list[tuple[str, str]]) -> list:
    """Converts (platform, table_name) pairs into DataHub Airflow inlet/outlet entities."""
    if DatahubDataset is None:
        return []
    return [DatahubDataset(platform, table_name) for platform, table_name in table_specs]


def spark_task(
    task_id: str,
    script: str,
    args: list[str],
    inlets: list | None = None,
    outlets: list | None = None,
) -> SparkSubmitOperator:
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
        inlets=inlets or [],
        outlets=outlets or [],
    )


def emit_datahub_task(layer_name: str, report_path: str) -> PythonOperator:
    """Creates a PythonOperator that pushes Spark validation assertions to DataHub."""

    def _run_emitter(report: str) -> None:
        from airflow.models import Variable
        from src.datahub_emitter import emit_validation_assertions

        gms_url = Variable.get("datahub_gms_url", default_var="http://datahub-gms:8080")
        emit_validation_assertions(report_path=report, gms_url=gms_url)

    return PythonOperator(
        task_id=f"emit_datahub_{layer_name}",
        python_callable=_run_emitter,
        op_kwargs={"report": report_path},
    )


def publish_dataset(dataset: Dataset, task_id: str):
    """Emits an Airflow Dataset event after validation passes to trigger downstream DAGs."""

    @task(task_id=task_id, outlets=[dataset])
    def _emit() -> str:
        return dataset.uri

    return _emit()
