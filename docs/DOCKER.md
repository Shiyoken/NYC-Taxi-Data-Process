# Docker & Docker Compose Setup

## 1. Overview (`docker-compose.yml`)

All platform services are managed in [`docker-compose.yml`](../docker-compose.yml). Every persistent volume is bind-mounted under `D:/docker-data/` so large datasets and logs never fill up the `C:` drive.

| Service | Profile | Host Port(s) | Role |
| :--- | :--- | :--- | :--- |
| `minio` | *(always-on)* | `9000` (S3 API), `9001` (Web UI) | S3-compatible Lakehouse storage (Delta Lake) |
| `postgres` | *(always-on)* | `5432` | Gold Data Warehouse (`rideshare_db`) |
| `spark-master` | `batch` | `7077` (RPC), `9090` (Web UI) | Spark Standalone cluster master |
| `spark-worker` | `batch` | `8081` (Web UI) | Spark executor (4 cores, 4 GB RAM) |
| `spark-history` | `batch` | `18080` | Spark History Server for finished jobs |
| `airflow-db` | `batch`, `governance` | *(internal `5432`)* | Shared metadata DB for Airflow & DataHub |
| `airflow-webserver` | `batch` | `8080` | Airflow Web UI |
| `airflow-scheduler` | `batch` | *(internal)* | Orchestrates `dp0`–`dp3` DAGs |
| `kafka` | `stream`, `governance` | `9092` | Kafka broker (KRaft mode, shared by streaming & DataHub) |
| `kafka-ui` | `stream` | `8085` | Web UI to inspect Kafka topics & messages |
| `flink-jobmanager` | `stream` | `8082` | Apache Flink Web UI & coordinator |
| `flink-taskmanager` | `stream` | *(internal)* | Flink stream worker (4 task slots) |
| `datahub-opensearch` | `governance` | *(internal `9200`)* | Search & lineage graph index for DataHub |
| `datahub-gms` | `governance` | `8088` | DataHub backend metadata REST API |
| `datahub-frontend` | `governance` | `9002` | DataHub Web UI (Catalog, Lineage, Validation) |

*(One-shot init containers `airflow-init`, `kafka-init`, `datahub-db-init`, and `datahub-system-update` run once on startup and exit automatically.)*

---

## 2. Optimization Techniques

### a. Multi-stage Build (`Dockerfile` & `Dockerfile.airflow`)

Normally, we will write a single-stage Dockerfile, with build tools: `gcc`, `g++`, and `libpq-dev`. And we leave those heavy compilers caches inside the final image => Lead to **huge image sizes**, **slower builds/pulls**, and a **larger security attack surface**.

Instead, we split the build into **two stages**:
- **Stage 1 (`builder`):** Uses `python:3.10-slim`, installs `gcc`, `g++`, `libpq-dev`, and compiles all Python packages from `requirements.txt` with `--no-cache-dir`.
- **Stage 2 (`runtime`):** Starts from a fresh `python:3.10-slim`, installs only the tiny runtime library `libpq5`, and copies only the compiled packages (`/root/.local`) from Stage 1. All compilers and build caches are thrown away.

We apply the same multi-stage idea in [`Dockerfile.airflow`](../Dockerfile.airflow): 
+ Stage 1 pulls Java + Spark 3.5.1 + Delta/S3A JARs from `nyc-spark:3.5.1`
+ Stage 2 (`apache/airflow:slim-2.10.5-python3.10`) copies only those files and strips `__pycache__`. 

We also use `.dockerignore` to exclude `data/`, `.venv/`, and `.git/`, keeping the Docker build context under **1 MB** (`~836 KB`).

#### Benchmark: `Dockerfile.standard` vs. `Dockerfile` (Fair Comparison — Same `requirements.txt`)

| Image | Dockerfile | Base Image | Build Type | Final Size | Reduction |
| :--- | :--- | :--- | :--- | :---: | :---: |
| `nyc-generator:standard` | [`Dockerfile.standard`](../Dockerfile.standard) | `python:3.10` (full) | Single-stage (keeps `gcc`/`g++` + cache) | **5.07 GB** | Baseline |
| `nyc-generator:optimized` | [`Dockerfile`](../Dockerfile) | `python:3.10-slim` | Multi-stage (`--no-cache-dir`, runtime-only) | **1.71 GB** | **-3.36 GB (-66.3%)** |

Other custom platform images: `nyc-spark:3.5.1` (`2.11 GB`), `nyc-airflow:2.10.5` (`2.90 GB`), `nyc-flink:1.19.1` (`3.23 GB`).

---

### b. Docker Compose `--profile` Isolation

- **Before:** Every time we ran `docker compose up`, every service in the platform (Spark, Airflow, Kafka, Flink, DataHub) started at the same time — wasting laptop RAM and CPU on tools we weren't using.
- **After:** We assign profile tags (`batch`, `stream`, `governance`) so we only start the exact part we need, while reusing shared services (`kafka` and `airflow-db`) instead of running duplicates:

```powershell
# Batch + Data Governance only (no Flink RAM used)
docker compose --profile batch --profile governance up -d

# Streaming only (no Spark, Airflow, or DataHub RAM used)
docker compose --profile stream up -d
```
