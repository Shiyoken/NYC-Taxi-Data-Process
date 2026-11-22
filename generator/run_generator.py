"""Command-line entry point. Writes FILES only (local folder or MinIO). It never touches Postgres.

Examples (run from the project root):
    python -m generator.run_generator --preset S --months 2024-12 2025-01 --seed-dir data/seed --out data/dept-source
    python -m generator.run_generator --preset L --start 2024-01 --end 2025-12 --out s3://dept-source
    python -m generator.run_generator --preset L --start 2024-01 --end 2025-12 --out s3://dept-source --resume
"""
from __future__ import annotations
import argparse
import json
from dataclasses import asdict
from pathlib import Path

import numpy as np

from generator.cfg import PRESETS, make_cfg, month_range
from generator.population import World, write_drivers, write_riders, zone_weights_from_seed
from generator.resume import (build_manifest, clear_markers, diff_manifest, load_month, merge_stats, month_done,
                              new_stats, read_manifest, save_month, write_manifest)
from generator.trips import run_month
from src.storage import dir_size_bytes, get_fs


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--preset", default="S", choices=list(PRESETS))
    ap.add_argument("--months", nargs="+"); ap.add_argument("--start"); ap.add_argument("--end")
    ap.add_argument("--seed-dir", default="data/seed"); ap.add_argument("--out", default="data/dept-source")
    ap.add_argument("--resume", action="store_true",
                    help="continue an interrupted run: skip months already complete (settings must be unchanged)")
    for name, typ in [("seed", int), ("dup-rate", float), ("hot-share", float), ("n-hot-riders", int), ("v2-start", str),
                      ("v3-start", str), ("batch-rows", int), ("max-rows-per-month", int), ("n-riders", int),
                      ("write-delay-ms", int), ("write-retries", int)]:
        ap.add_argument(f"--{name}", type=typ)
    return ap.parse_args(argv)


def main(argv=None):
    a = parse_args(argv)
    months = a.months or (month_range(a.start, a.end) if a.start and a.end else ["2024-12", "2025-01"])
    overrides = {k: getattr(a, k) for k in ["seed", "dup_rate", "hot_share", "n_hot_riders", "v2_start", "v3_start",
                                           "batch_rows", "max_rows_per_month", "n_riders",
                                           "write_delay_ms", "write_retries"]}
    cfg = make_cfg(a.preset, **overrides)
    paths = [Path(a.seed_dir) / f"fhvhv_tripdata_{m}.parquet" for m in months]
    missing = [str(p) for p in paths if not p.exists()]
    if missing:
        raise FileNotFoundError(f"Missing seed files (run scripts/download_seed.py): {missing}")
    fs, root = get_fs(a.out)
    fs.create_dir(f"{root}/_truth", recursive=True)

    manifest = build_manifest(cfg, months, paths)
    old_manifest = read_manifest(fs, root)
    if a.resume:
        if old_manifest is None:
            raise SystemExit("[RESUME] no run_manifest.json found in the output, so I cannot verify it. "
                             "Run once without --resume (empty the output first if it holds older data).")
        problems = diff_manifest(old_manifest, manifest)
        if problems:
            raise SystemExit("[RESUME] refused, this run differs from the interrupted one:\n  - " + "\n  - ".join(problems) +
                             "\nUse the SAME month list and settings, or empty the output and run without --resume.")
    else:
        if old_manifest is not None and diff_manifest(old_manifest, manifest):
            print("[WARN] the output already holds data from a different configuration; files that this run does not "
                  "overwrite will stay behind. Empty the output first unless you know what you are doing.")
        clear_markers(fs, root)                    # markers of an older run must not count as 'done'
        write_manifest(fs, root, manifest)

    print(f"Preset {a.preset}: {cfg.n_riders:,} riders, {sum(cfg.driver_pools.values()):,} drivers, months {months[0]}..{months[-1]}")
    world = World(cfg, zone_weights_from_seed(paths))
    write_riders(world, fs, root)
    n_changes = write_drivers(world, months, fs, root)
    stats = new_stats(cfg.n_riders, world.n_drivers)
    skipped, generated = [], []
    for i, (m, p) in enumerate(zip(months, paths)):
        if a.resume and month_done(fs, root, m):
            print(f"Month {m}  [SKIP] already complete")
            merge_stats(stats, load_month(fs, root, m, cfg.n_riders, world.n_drivers))
            skipped.append(m)
            continue
        print(f"Month {m}")
        part = new_stats(cfg.n_riders, world.n_drivers)
        run_month(world, m, i, p, fs, root, part)
        save_month(fs, root, m, part)              # marker is written last: the month is now complete
        merge_stats(stats, part)
        generated.append(m)

    rc = np.sort(stats["rider_counts"])[::-1]; tot = int(rc.sum())
    report = {
        "rows_unique": stats["rows_unique"], "rows_duplicate": stats["rows_dup"],
        "duplicate_rate": round(stats["rows_dup"] / stats["rows_unique"], 4),
        "rider_top1_share": round(float(rc[0] / tot), 4), "rider_top10_share": round(float(rc[:10].sum() / tot), 4),
        "riders_total": cfg.n_riders, "riders_with_trips": int((rc > 0).sum()),
        "drivers_total": world.n_drivers, "drivers_with_trips": int((stats["driver_counts"] > 0).sum()),
        "driver_top1_share": round(float(stats["driver_counts"].max() / tot), 6),
        "home_zone_match_share_non_business": round(stats["home_match_num"] / max(stats["home_match_den"], 1), 3),
        "unknown_license_rows": stats["unknown_license_rows"], "driver_changes_logged": n_changes,
        "expected_dim_driver_scd2_rows": world.n_drivers + n_changes,
        "trips_csv_gb": round(dir_size_bytes(fs, f"{root}/trips") / 1e9, 3),
        "schema_versions": stats["schema_versions"], "rows_by_month": stats["rows_by_month"],
        "resume": {"resumed": a.resume, "months_skipped": skipped, "months_generated": generated},
    }
    with fs.open_output_stream(f"{root}/_truth/stats_report.json") as s:
        s.write(json.dumps(report, indent=2).encode())
    with fs.open_output_stream(f"{root}/_truth/config_used.json") as s:
        s.write(json.dumps(asdict(cfg), indent=2).encode())
    print("\n--- GENERATION COMPLETE ---")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
