"""
Initialize MinIO S3 Buckets using the central configuration.
"""
import sys
from pathlib import Path
import boto3
from botocore.exceptions import ClientError

# Add project root to sys.path so we can import src.config
sys.path.append(str(Path(__file__).resolve().parent.parent))
from src.config import MINIO_ENDPOINT_URL, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, BUCKETS


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT_URL,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def init_buckets():
    s3 = get_s3_client()
    existing_buckets = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]

    print("--- Initializing MinIO Buckets ---")
    for bucket in BUCKETS:
        if bucket in existing_buckets:
            print(f"[EXISTS]  s3://{bucket}")
        else:
            try:
                s3.create_bucket(Bucket=bucket)
                print(f"[CREATED] s3://{bucket}")
            except ClientError as e:
                print(f"[ERROR]   Failed to create s3://{bucket}: {e}")


if __name__ == "__main__":
    init_buckets()
