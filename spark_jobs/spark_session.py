"""Helper to initialize a SparkSession and write validation reports."""
from __future__ import annotations
import json
import os
from pathlib import Path
from pyspark.sql import SparkSession


def write_validation_report(
    report_path: str | None,
    pipeline_name: str,
    checks: list[dict],
    all_passed: bool,
) -> None:
    """Writes a compact JSON summary of validation checks for DataHub assertions."""
    if not report_path:
        return
    output_file = Path(report_path)
    output_file.parent.mkdir(parents=True, exist_ok=True)
    payload = {"pipeline": pipeline_name, "passed": all_passed, "checks": checks}
    output_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def get_spark_session(
    app_name: str = "NYC_Ingestion",
    extra_configs: dict[str, str] | None = None,
) -> SparkSession:
    """Builds or reuses the singleton SparkSession configured for Delta Lake and MinIO."""
    minio_endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
    minio_access_key = os.environ["MINIO_ACCESS_KEY"]
    minio_secret_key = os.environ["MINIO_SECRET_KEY"]

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", "file:///tmp/spark-events")
    )

    if extra_configs:
        for k, v in extra_configs.items():
            builder = builder.config(k, v)

    return builder.getOrCreate()
