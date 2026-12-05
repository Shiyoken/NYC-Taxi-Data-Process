"""Seeds Airflow Connections, Variables, and spark_pool into the Airflow metadata DB."""
from __future__ import annotations
import json
import os

from airflow.models import Connection, Pool, Variable
from airflow.utils.session import create_session

ENV = os.environ

CONNECTIONS = [
    Connection(
        conn_id="spark_nyc",
        conn_type="spark",
        host="spark://spark-master",
        port=7077,
        extra=json.dumps({"deploy-mode": "client", "spark-binary": "spark-submit"}),
        description="Spark Standalone master for DP0-DP3 batch jobs",
    ),
    Connection(
        conn_id="minio_s3",
        conn_type="aws",
        login=ENV["MINIO_ROOT_USER"],
        password=ENV["MINIO_ROOT_PASSWORD"],
        extra=json.dumps({"endpoint_url": "http://minio:9000", "region_name": "us-east-1"}),
        description="MinIO S3 lakehouse storage",
    ),
    Connection(
        conn_id="postgres_dwh",
        conn_type="postgres",
        host="postgres",
        port=5432,
        schema=ENV.get("POSTGRES_DB", "rideshare_db"),
        login=ENV["POSTGRES_USER"],
        password=ENV["POSTGRES_PASSWORD"],
        description="PostgreSQL Gold Data Warehouse",
    ),
    Connection(
        conn_id="datahub_rest_default",
        conn_type="datahub_rest",
        host="http://datahub-gms:8080",
        description="DataHub GMS metadata and lineage endpoint",
    ),
]

VARIABLES = {
    "spark_jobs_dir": "/opt/spark-apps",
    "project_dir": "/opt/project",
    "source_bucket": "s3a://dept-source",
    "bronze_bucket": "s3a://bronze",
    "silver_bucket": "s3a://silver",
    "gold_bucket": "s3a://gold",
    "features_bucket": "s3a://gold",
    "target_months": "2024-11,2024-12,2025-01,2025-02,2025-08",
    "pg_fact_months": "2024-11",
    "pg_gold_schema": "gold",
    "spark_driver_memory": "2g",
    "spark_executor_memory": "4g",
    "datahub_gms_url": "http://datahub-gms:8080",
}


def main() -> None:
    """Upserts Connections, Variables, and the 1-slot Spark resource pool."""
    with create_session() as session:
        for conn in CONNECTIONS:
            session.query(Connection).filter(Connection.conn_id == conn.conn_id).delete()
            session.add(conn)
        session.commit()

    for key, val in VARIABLES.items():
        Variable.set(key, val)

    Pool.create_or_update_pool(
        "spark_pool",
        slots=1,
        description="Serializes Spark apps on the single 4G/4-core worker",
        include_deferred=False,
    )
    print("Airflow setup complete: connections, variables, and spark_pool registered.")


if __name__ == "__main__":
    main()
