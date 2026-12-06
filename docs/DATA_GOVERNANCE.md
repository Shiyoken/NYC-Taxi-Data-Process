# Data Governance (DataHub: Catalog, Lineage & Validation)

## 1. Architecture & Why We Built It This Way

We use **DataHub** as our central metadata catalog, lineage graph, and data validation dashboard (`http://localhost:9002`). 
To keep local resource usage lightweight, DataHub runs under `profiles: ["governance"]` and **reuses our existing `kafka` broker and `airflow-db` Postgres** (adding a dedicated `datahub` database) alongside a single-node **OpenSearch** index stored on `D:/docker-data/nyc-datahub/`.

```text
Airflow DAGs (dp0–dp3)
  ├─ inlets / outlets (built-in acryl-datahub-airflow-plugin) ──► DataHub GMS (:8088) ──► Lineage Graph
  └─ Spark validate_*.py ─► validation_*.json ─► src/datahub_emitter.py ──► DataHub GMS ──► Validation Tab (✅)
```
---

## 2. Catalog & End-to-End Lineage (`4 Pipelines`, `37 Datasets`)

Every Airflow DAG declares explicit `inlets` and `outlets` using `acryl-datahub-airflow-plugin` (`DataHubListener`). DataHub automatically links each pipeline to its upstream inputs and downstream outputs:
- **`dp0_raw_to_bronze`:** `s3` (`dept_source.*`) → `delta-lake` (`bronze.raw_*`)
- **`dp1_bronze_to_silver`:** `bronze.raw_*` → `silver.*` (`silver_trips`, `silver_riders`, `silver_drivers_scd2`, `silver_taxi_zones`)
- **`dp2_silver_to_gold`:** `silver.*` → `gold.*` (`dim_*`, `fact_trips`, `obt_trips`, `mart_*`)
- **`dp3_gold_to_features`:** `gold.fact_trips` → `gold.feat_zone_daily_stats`, `gold.feat_od_route_stats` + `postgres` (`rideshare_db.gold.*`)

![DataHub End-to-End Lineage](images/governance/datahub_lineage_bronze_silver_gold.png)
*DataHub lineage graph tracing tables and Airflow pipelines from `dept_source` through Bronze, Silver, Gold, Offline Features, and PostgreSQL DWH.*

---

## 3. Data Validation Assertions (`25 Green Assertions`)

Each pipeline's validation stage publishes PASS/FAIL assertions directly to the **Validation** tab of every target table in DataHub:

| Pipeline | Tables Validated | Checks Published to DataHub |
| :--- | :--- | :--- |
| `dp0_raw_to_bronze` | `bronze.raw_trips`, `raw_riders`, `raw_driver_snapshots`, `raw_taxi_zones` | Per-month row parity vs. source CSVs, zero null audit/key columns (`5` assertions) |
| `dp1_bronze_to_silver` | `silver.silver_trips`, `silver_drivers_scd2`, `silver_riders`, `silver_taxi_zones` | Unique `trip_id` dedup, v1–v3 schema unification, SCD2 single active row & zero timeline gaps, unique PKs (`6` assertions) |
| `dp2_silver_to_gold` | `gold.fact_trips`, `obt_trips`, `dim_driver`, `mart_daily_zone_revenue`, `mart_driver_monthly` | Silver==Fact==OBT row parity, 5-dim FK integrity, SCD2 validity, valid derived metrics, mart reconciliation (`7` assertions) |
| `dp3_gold_to_features` | `gold.feat_zone_daily_stats`, `gold.feat_od_route_stats` | Non-null entity keys & `event_timestamp`/`created`, zero duplicate `(entity, event_timestamp)`, non-negative metrics, `7d <= 30d` consistency (`7` assertions) |

![DataHub Validation — Bronze](images/governance/datahub_validation_bronze.png)
*DataHub Validation tab on `bronze.raw_trips` showing green PASS assertions from `dp0_raw_to_bronze`.*

![DataHub Validation — Silver, Gold & Features](images/governance/datahub_validation_silver_gold.png)

![DataHub Validation — Silver, Gold & Features](images/governance/datahub_validation_gold_features.png)
*DataHub Validation assertions on downstream Silver, Gold, and Offline Feature tables.*