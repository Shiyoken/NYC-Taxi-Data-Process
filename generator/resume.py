"""Resume support, so an interrupted run (battery, crash) does not cost the whole run.

How it works
  * run_manifest.json  - written at the start of a fresh run: the settings, the month list, the seed file sizes.
                         --resume refuses to continue if any of these changed (that would mix two different worlds).
  * month_done_YYYY-MM.json + month_counts_YYYY-MM.npz - written AFTER everything of a month is on disk
                         (CSV files, duplicate log). A month without its marker is regenerated from scratch.
  * Riders, driver snapshots and the world itself are always rebuilt from the FULL month list.
    They are deterministic, so rewriting them produces identical files.
  * The per-month counters saved in the markers keep the final stats report complete for skipped months.
"""
from __future__ import annotations
import io
import json
from dataclasses import asdict
from pathlib import Path

import numpy as np
import pyarrow.fs as pafs

SCALARS = ["rows_unique", "rows_dup", "unknown_license_rows", "home_match_num", "home_match_den"]


def new_stats(n_riders: int, n_drivers: int) -> dict:
    return dict(rows_unique=0, rows_dup=0, unknown_license_rows=0, home_match_num=0, home_match_den=0,
                rider_counts=np.zeros(n_riders, np.int64), driver_counts=np.zeros(n_drivers, np.int64),
                schema_versions={}, rows_by_month={})


def merge_stats(total: dict, part: dict) -> None:
    for k in SCALARS:
        total[k] += part[k]
    total["rider_counts"] += part["rider_counts"]
    total["driver_counts"] += part["driver_counts"]
    total["schema_versions"].update(part["schema_versions"])
    total["rows_by_month"].update(part["rows_by_month"])


def _exists(fs, path: str) -> bool:
    return fs.get_file_info(path).type == pafs.FileType.File


def _read(fs, path: str) -> bytes:
    with fs.open_input_stream(path) as s:
        return s.read()


def _write(fs, path: str, data: bytes) -> None:
    with fs.open_output_stream(path) as s:
        s.write(data)


# ---------- per-month completion markers ----------
def save_month(fs, root: str, month: str, part: dict) -> None:
    buf = io.BytesIO()
    np.savez_compressed(buf, riders=part["rider_counts"].astype(np.int32), drivers=part["driver_counts"].astype(np.int32))
    _write(fs, f"{root}/_truth/month_counts_{month}.npz", buf.getvalue())
    meta = {k: int(part[k]) for k in SCALARS}
    meta["schema_version"] = part["schema_versions"][month]
    meta["rows_read"] = part["rows_by_month"][month]
    _write(fs, f"{root}/_truth/month_done_{month}.json", json.dumps(meta).encode())   # LAST: this marks the month complete


def month_done(fs, root: str, month: str) -> bool:
    return _exists(fs, f"{root}/_truth/month_done_{month}.json") and _exists(fs, f"{root}/_truth/month_counts_{month}.npz")


def load_month(fs, root: str, month: str, n_riders: int, n_drivers: int) -> dict:
    meta = json.loads(_read(fs, f"{root}/_truth/month_done_{month}.json"))
    z = np.load(io.BytesIO(_read(fs, f"{root}/_truth/month_counts_{month}.npz")))
    if len(z["riders"]) != n_riders or len(z["drivers"]) != n_drivers:
        raise SystemExit(f"[RESUME] saved counters for {month} do not match the population size; run without --resume")
    part = new_stats(n_riders, n_drivers)
    for k in SCALARS:
        part[k] = meta[k]
    part["rider_counts"] = z["riders"].astype(np.int64)
    part["driver_counts"] = z["drivers"].astype(np.int64)
    part["schema_versions"][month] = meta["schema_version"]
    part["rows_by_month"][month] = meta["rows_read"]
    return part


def clear_markers(fs, root: str) -> None:
    """A fresh run invalidates every marker of an earlier run."""
    for i in fs.get_file_info(pafs.FileSelector(f"{root}/_truth", allow_not_found=True)):
        name = Path(i.path).name
        if i.type == pafs.FileType.File and (name.startswith("month_done_") or name.startswith("month_counts_")):
            fs.delete_file(i.path)


# ---------- run manifest ----------
def build_manifest(cfg, months: list[str], seed_paths: list) -> dict:
    m = {"manifest_version": 1, "cfg": asdict(cfg), "months": list(months),
         "seed_sizes": {mo: Path(p).stat().st_size for mo, p in zip(months, seed_paths)}}
    return json.loads(json.dumps(m))        # normalise (tuples, ints) so comparisons are exact


def read_manifest(fs, root: str) -> dict | None:
    p = f"{root}/_truth/run_manifest.json"
    return json.loads(_read(fs, p)) if _exists(fs, p) else None


def write_manifest(fs, root: str, manifest: dict) -> None:
    _write(fs, f"{root}/_truth/run_manifest.json", json.dumps(manifest, indent=2).encode())


def diff_manifest(old: dict, new: dict) -> list[str]:
    out = []
    if old.get("months") != new["months"]:
        out.append(f"month list differs: {old.get('months')} vs {new['months']}")
    # Operational/retry settings do not affect data generation logic and may be adjusted upon resume
    operational_keys = {"write_delay_ms", "write_retries"}
    for k in sorted(set(old.get("cfg", {})) | set(new["cfg"])):
        if k in operational_keys:
            continue
        if old.get("cfg", {}).get(k) != new["cfg"].get(k):
            out.append(f"setting '{k}' differs: {old.get('cfg', {}).get(k)} vs {new['cfg'].get(k)}")
    if old.get("seed_sizes") != new["seed_sizes"]:
        out.append("seed files differ (sizes changed)")
    return out
