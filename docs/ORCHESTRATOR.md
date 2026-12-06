# Data Pipeline Orchestration (Apache Airflow)

## 1. Overview & Centralized Configuration

All batch pipelines are orchestrated by **Apache Airflow 2.10.5** (`LocalExecutor`) using 

- **Connections:** `spark_nyc` (Spark Standalone), `minio_s3` (MinIO Lakehouse), `postgres_dwh` (PostgreSQL Gold DWH), `datahub_rest_default` (DataHub GMS).
- **Variables:** `source_bucket` (`s3a://dept-source`), `bronze_bucket` (`s3a://bronze`), `silver_bucket` (`s3a://silver`), `gold_bucket` (`s3a://gold`), `target_months` (`2024-11,2024-12,2025-01,2025-02,2025-08`), `spark_driver_memory`, `spark_executor_memory`, `datahub_gms_url`.

![Airflow Connections](images/orchestration/airflow_connections_vars.png)
![Airflow Variables](images/orchestration/airflow_variables.png)
*Centralized Airflow Connections and Variables reused across all pipelines.*

---

## 2. Pipeline Architecture (`dp0`–`dp3`)

We organize the batch platform into **4 modular, Dataset-triggered DAGs** covering all 3 logical Lakehouse stages (Raw→Bronze, Bronze→Silver→Gold, and Gold→Offline Features). Each DAG follows the same reliable pattern: **Ingest/Transform → Validate → Emit DataHub Assertions → Publish Airflow Dataset** (so downstream DAGs only trigger after upstream validation passes).

```text
[Manual Trigger]
  dp0_raw_to_bronze      (Raw -> Bronze)           ──► lakehouse://bronze
        │
        ▼  (Auto-triggered by Airflow Dataset)
  dp1_bronze_to_silver   (Bronze -> Silver)        ──► lakehouse://silver
        │
        ▼
  dp2_silver_to_gold     (Silver -> Gold)          ──► lakehouse://gold
        │
        ▼
  dp3_gold_to_features   (Gold -> Features + DWH)  ──► lakehouse://features
```

| Pipeline (DAG) | Logical Stage | Tasks & Components |
| :--- | :--- | :--- |
| [`dp0_raw_to_bronze`](../airflow/dags/dp0_raw_to_bronze.py) | Raw → Bronze | `ingest_bronze` (`raw_to_bronze.py`) → `validate_bronze` (`validate_bronze.py`) → `emit_datahub_bronze` → `publish_bronze` |
| [`dp1_bronze_to_silver`](../airflow/dags/dp1_bronze_to_silver.py) | Bronze → Silver | `bronze_to_silver` (`bronze_to_silver.py`: dedup, v1–v3 schema unify, SCD2) → `validate_silver` → `emit_datahub_silver` → `publish_silver` |
| [`dp2_silver_to_gold`](../airflow/dags/dp2_silver_to_gold.py) | Silver → Gold | `silver_to_gold` (`silver_to_gold.py`: Star Schema `dim_*`, `fact_trips`, `obt_trips`, `mart_*`) → `validate_gold` → `emit_datahub_gold` → `publish_gold` |
| [`dp3_gold_to_features`](../airflow/dags/dp3_gold_to_features.py) | Offline Features + DWH | `build_offline_features` (`gold_to_offline_features.py`: `feat_*`) → `validate_dp3` → `load_gold_to_postgres` → `emit_datahub_features` → `publish_features` |

![Airflow DAGs Overview](images/orchestration/airflow_dags_overview.png)
*All 4 Airflow DAGs (`dp0`–`dp3`) completing cleanly on the 5-month primary dataset.*

![Airflow Dataset Chaining](images/orchestration/airflow_datasets_graph.png)
*Airflow Dataset dependency graph showing automatic downstream triggering after each validation gate passes.*

![DP3 Task Graph](images/orchestration/airflow_dp3_graph.png)
*Task-level graph of `dp3_gold_to_features` showing Spark feature generation, validation, Postgres DWH load, and DataHub emission.*