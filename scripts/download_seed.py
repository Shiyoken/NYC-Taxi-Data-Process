"""Download the TLC HVFHV seed months and the taxi zone lookup (idempotent, atomic, validated).

Usage:
    python download_seed.py --start 2024-01 --end 2025-12 --out D:/nyc-hvfhv/data/seed
Writes <out>/fhvhv_tripdata_YYYY-MM.parquet, <out>/taxi_zone_lookup.csv and <out>/manifest.json
"""
from __future__ import annotations
import argparse, json, os, time
from pathlib import Path
import pyarrow.parquet as pq
import requests
from tqdm import tqdm

BASE_URL = os.getenv("TLC_BASE_URL", "https://d37ci6vzurychx.cloudfront.net")
NOT_PUBLISHED = {403, 404}          # CloudFront can answer 403 (not 404) for files that do not exist


def month_range(start: str, end: str) -> list[str]:
    y, m = map(int, start.split("-")); ey, em = map(int, end.split("-"))
    out = []
    while (y, m) <= (ey, em):
        out.append(f"{y}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def valid_parquet(path: Path) -> bool:
    """A truncated download has no Parquet footer, so reading the metadata fails."""
    try:
        return pq.ParquetFile(path).metadata.num_rows > 0
    except Exception:
        return False


def valid_zone_csv(path: Path) -> bool:
    try:
        return "LocationID" in path.read_text(encoding="utf-8").splitlines()[0]
    except Exception:
        return False


def download(url: str, dest: Path, check, retries: int = 3) -> str:
    """Returns 'exists', 'downloaded' or 'missing'. Never leaves a half-written file at `dest`."""
    if dest.exists():
        if check(dest):
            return "exists"
        print(f"[CORRUPT] {dest.name} failed validation, downloading again")
        dest.unlink()
    tmp = dest.with_name(dest.name + ".part")
    for attempt in range(1, retries + 1):
        try:
            with requests.get(url, stream=True, timeout=(10, 60)) as r:
                if r.status_code in NOT_PUBLISHED:
                    return "missing"
                r.raise_for_status()
                total = int(r.headers.get("content-length", 0))
                with open(tmp, "wb") as f, tqdm(total=total, unit="B", unit_scale=True, desc=dest.name) as bar:
                    for chunk in r.iter_content(chunk_size=1 << 20):
                        f.write(chunk); bar.update(len(chunk))
            if total and tmp.stat().st_size != total:
                raise IOError(f"size mismatch: got {tmp.stat().st_size}, expected {total}")
            if not check(tmp):
                raise IOError("downloaded file failed validation")
            tmp.replace(dest)                                   # atomic: dest is either absent or complete
            return "downloaded"
        except (requests.RequestException, IOError) as e:
            print(f"[RETRY {attempt}/{retries}] {dest.name}: {e}")
            time.sleep(2 ** attempt)
    raise RuntimeError(f"giving up on {url}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2024-01"); ap.add_argument("--end", default="2025-12")
    ap.add_argument("--out", default="data/seed")
    a = ap.parse_args()
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)

    print(download(f"{BASE_URL}/misc/taxi_zone_lookup.csv", out / "taxi_zone_lookup.csv", valid_zone_csv), "taxi_zone_lookup.csv")
    manifest, prev_cols = {}, None
    for m in month_range(a.start, a.end):
        name = f"fhvhv_tripdata_{m}.parquet"
        status = download(f"{BASE_URL}/trip-data/{name}", out / name, valid_parquet)
        if status == "missing":
            print(f"[SKIP] {m} is not published"); continue
        meta = pq.ParquetFile(out / name)
        cols = meta.schema_arrow.names
        manifest[m] = {"rows": meta.metadata.num_rows, "size_mb": round((out / name).stat().st_size / 2**20, 1), "n_columns": len(cols),
                       "added_vs_prev": sorted(set(cols) - set(prev_cols or cols)), "removed_vs_prev": sorted(set(prev_cols or cols) - set(cols))}
        if manifest[m]["added_vs_prev"] or manifest[m]["removed_vs_prev"]:
            print(f"[SCHEMA CHANGE] {m}: +{manifest[m]['added_vs_prev']} -{manifest[m]['removed_vs_prev']}")
        prev_cols = cols
        print(f"[{status.upper()}] {name}: {manifest[m]['rows']:,} rows, {manifest[m]['size_mb']} MB")
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
