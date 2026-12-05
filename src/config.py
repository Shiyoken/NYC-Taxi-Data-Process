"""Connection settings, read from environment variables or .env file (defaults suit a local docker-compose).
"""
import os
from pathlib import Path

# Load .env file if present
def _load_dotenv(env_path: Path):
    if not env_path.is_file():
        return
    try:
        from dotenv import load_dotenv
        load_dotenv(env_path)
    except ImportError:
        # Fallback basic parser if python-dotenv is not installed
        with open(env_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip("'\"")
                if k not in os.environ:
                    os.environ[k] = v

_env_file = Path(__file__).resolve().parent.parent / ".env"
_load_dotenv(_env_file)

# --- MinIO S3 Settings ---
_raw_endpoint = os.getenv("MINIO_ENDPOINT", "localhost:9000")
# Clean endpoint for PyArrow (host:port)
MINIO_ENDPOINT = _raw_endpoint.replace("http://", "").replace("https://", "").rstrip("/")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"
MINIO_ENDPOINT_URL = f"{'https' if MINIO_SECURE else 'http'}://{MINIO_ENDPOINT}"

MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY") or os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY") or os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "dept-source")
BUCKETS = [MINIO_BUCKET, "bronze", "silver", "gold"]

# --- PostgreSQL Settings ---
PG_HOST = os.getenv("PG_HOST") or os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT") or os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("PG_DB") or os.getenv("POSTGRES_DB", "rideshare_db")
PG_USER = os.getenv("PG_USER") or os.getenv("POSTGRES_USER", "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD") or os.getenv("POSTGRES_PASSWORD", "postgres")

# --- Kafka Streaming Settings ---
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "trips_raw_events")
KAFKA_TOPIC_FEATURES = os.getenv("KAFKA_TOPIC_FEATURES", "feat_zone_realtime_15m")
KAFKA_TOPIC_DLQ = os.getenv("KAFKA_TOPIC_DLQ", "trips_late_dlq")
