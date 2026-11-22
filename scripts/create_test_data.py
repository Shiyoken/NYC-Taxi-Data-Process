"""
Create dept-source-test bucket in MinIO and server-side copy a 4-month test slice.
"""
from pathlib import Path
import sys
import boto3
from botocore.exceptions import ClientError
from tqdm import tqdm

# Add project root to sys.path
sys.path.append(str(Path(__file__).parent.parent))
from src.config import MINIO_ACCESS_KEY, MINIO_ENDPOINT, MINIO_SECRET_KEY

SRC_BUCKET = "dept-source"
DEST_BUCKET = "dept-source-test"
TARGET_MONTHS = ["2024-11", "2024-12", "2025-01", "2025-02", "2025-08"]


def get_s3():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT if MINIO_ENDPOINT.startswith("http") else f"http://{MINIO_ENDPOINT}",
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def main():
    s3 = get_s3()

    # 1. Ensure DEST_BUCKET exists
    existing = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if DEST_BUCKET not in existing:
        s3.create_bucket(Bucket=DEST_BUCKET)
        print(f"[CREATED] s3://{DEST_BUCKET}")
    else:
        print(f"[EXISTS]  s3://{DEST_BUCKET}")

    # 2. Find objects to copy
    print(f"\nScanning s3://{SRC_BUCKET} for test slice items...")
    paginator = s3.get_paginator("list_objects_v2")
    to_copy = []

    for page in paginator.paginate(Bucket=SRC_BUCKET):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            # Copy matching trip months
            if any(f"trips/year_month={m}/" in key for m in TARGET_MONTHS):
                to_copy.append(key)
            # Copy all riders and drivers
            elif key.startswith("riders/") or key.startswith("drivers/"):
                to_copy.append(key)
            # Copy relevant truth files
            elif key == "_truth/driver_changes.parquet" or any(f"duplicates_{m}.parquet" in key for m in TARGET_MONTHS):
                to_copy.append(key)

    print(f"Found {len(to_copy)} objects to copy.")

    # 3. Server-side copy
    print(f"Copying to s3://{DEST_BUCKET} via MinIO server-side copy...")
    for key in tqdm(to_copy, desc="Copying objects"):
        s3.copy_object(
            Bucket=DEST_BUCKET,
            Key=key,
            CopySource={"Bucket": SRC_BUCKET, "Key": key},
        )

    print(f"\n[DONE] Successfully populated s3://{DEST_BUCKET}!")


if __name__ == "__main__":
    main()