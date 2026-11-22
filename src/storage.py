"""One helper so the generator and loaders work on a local folder OR on MinIO/S3 with the same code."""
from __future__ import annotations
from pathlib import Path
import pyarrow.fs as pafs
from src import config as _cfg

MINIO_ENDPOINT = _cfg.MINIO_ENDPOINT
MINIO_ACCESS_KEY = _cfg.MINIO_ACCESS_KEY
MINIO_SECRET_KEY = _cfg.MINIO_SECRET_KEY
MINIO_SECURE = getattr(_cfg, "MINIO_SECURE", False)   # optional: a config without it still works


def get_fs(target: str, endpoint: str | None = None):
    """target = 'data/dept-source' (local) or 's3://dept-source/optional/prefix' (MinIO).

    Returns (filesystem, root_path). The MinIO bucket is created if it does not exist.
    """
    if target.startswith("s3://"):
        ep = (endpoint or MINIO_ENDPOINT).replace("http://", "").replace("https://", "").rstrip("/")
        fs = pafs.S3FileSystem(
            access_key=MINIO_ACCESS_KEY, secret_key=MINIO_SECRET_KEY,
            endpoint_override=ep, scheme="https" if MINIO_SECURE else "http",
            region="us-east-1", allow_bucket_creation=True,
        )
        return fs, target[len("s3://"):].rstrip("/")
    return pafs.LocalFileSystem(), str(Path(target))


def dir_size_bytes(fs, path: str) -> int:
    infos = fs.get_file_info(pafs.FileSelector(path, recursive=True, allow_not_found=True))
    return sum(i.size for i in infos if i.type == pafs.FileType.File and i.size)
