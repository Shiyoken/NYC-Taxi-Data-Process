"""Resume test: simulate a crash in the middle of a month, resume, and require output identical to an uninterrupted run.

    python -m tests.test_resume --target out_resume_test            # local folder
    python -m tests.test_resume --target s3://resume-test           # MinIO / S3 (set MINIO_* env vars)
Needs the fake seed:  python tests/make_fake_seed.py
"""
import argparse, contextlib, hashlib, io, json, os, sys
from pathlib import Path
import pyarrow.csv as pacsv
import pyarrow.fs as pafs

import generator.run_generator as rg
from src.storage import get_fs

BASE = ["--preset", "tiny", "--months", "2024-12", "2025-01", "2025-07", "--seed-dir", "data/seed_fake"]
EXCLUDE = ("run_manifest.json", "month_done_", "month_counts_", "stats_report.json", "config_used.json")
FAILS = []


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  [{detail}]" if detail else ""))
    if not ok:
        FAILS.append(name)


def run(target, *extra):
    with contextlib.redirect_stdout(io.StringIO()) as buf:
        rg.main(BASE + ["--out", target, *extra])
    return buf.getvalue()


def files(target):
    fs, root = get_fs(target)
    infos = fs.get_file_info(pafs.FileSelector(root, recursive=True, allow_not_found=True))
    return fs, root, [i for i in infos if i.type == pafs.FileType.File]


def tree_hash(target):
    fs, root, fl = files(target)
    h = hashlib.sha256()
    for i in sorted(fl, key=lambda x: x.path):
        name = Path(i.path).name
        if any(e in name for e in EXCLUDE):
            continue
        rel = i.path[len(root):].replace("\\", "/")
        with fs.open_input_stream(i.path) as s:
            h.update(rel.encode()); h.update(s.read())
    return h.hexdigest()[:12]


def markers(target):
    return sorted(Path(i.path).name for i in files(target)[2] if "month_done_" in Path(i.path).name)


def report(target):
    fs, root = get_fs(target)
    with fs.open_input_stream(f"{root}/_truth/stats_report.json") as s:
        return json.loads(s.read())


def clear(target):
    fs, root = get_fs(target)
    if target.startswith("s3://"):
        for i in files(target)[2]:
            fs.delete_file(i.path)
    else:
        import shutil; shutil.rmtree(root, ignore_errors=True)


def crash_in_third_month(target, *extra):
    """Raise on the 10th CSV write = in the middle of month 3 (months 1 and 2 have 4 writes each)."""
    orig, calls = pacsv.write_csv, {"n": 0}
    def boom(*a, **k):
        calls["n"] += 1
        if calls["n"] == 10:
            raise KeyboardInterrupt("simulated battery death")
        return orig(*a, **k)
    pacsv.write_csv = boom
    try:
        run(target, *extra)
        return False
    except KeyboardInterrupt:
        return True
    finally:
        pacsv.write_csv = orig


def refused(target, *extra, must_contain=""):
    try:
        run(target, *extra)
        return False, "not refused"
    except SystemExit as e:
        msg = str(e)
        return must_contain in msg, msg.splitlines()[0][:90] + ("  ..." if "\n" in msg else "")


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--target", required=True); a = ap.parse_args(); T = a.target
    clear(T)
    run(T); ref_hash, ref = tree_hash(T), report(T)
    print(f"reference run done: {len(markers(T))} months marked, hash {ref_hash}")

    print("\n-- 1. crash in the middle of month 3, then --resume")
    clear(T)
    check("crash happened", crash_in_third_month(T))
    check("only months 1-2 are marked complete", len(markers(T)) == 2, str(markers(T)))
    out = run(T, "--resume")
    rep = report(T)
    check("resume skipped 2 months, generated 1", rep["resume"]["months_skipped"] == ["2024-12", "2025-01"] and rep["resume"]["months_generated"] == ["2025-07"], str(rep["resume"]))
    check("resumed output identical to uninterrupted run", tree_hash(T) == ref_hash, f"{tree_hash(T)} vs {ref_hash}")
    same = {k: v for k, v in ref.items() if k not in ("resume", "trips_csv_gb")} == {k: v for k, v in rep.items() if k not in ("resume", "trips_csv_gb")}
    check("stats report identical (incl. skew, duplicates, volume)", same and ref["trips_csv_gb"] == rep["trips_csv_gb"])

    print("\n-- 2. resume when everything is already complete")
    run(T, "--resume"); rep = report(T)
    check("all 3 months skipped, output unchanged", rep["resume"]["months_generated"] == [] and tree_hash(T) == ref_hash)

    print("\n-- 3. refusals")
    ok, msg = refused(T, "--resume", "--dup-rate", "0.05", must_contain="dup_rate"); check("changed setting is refused", ok, msg)
    ok, msg = refused(T, "--resume", "--hot-share", "0.2", must_contain="hot_share"); check("another changed setting is refused", ok, msg)
    clear(T + "_empty" if not T.startswith("s3://") else T + "-empty")
    ok, msg = refused(T + "_empty" if not T.startswith("s3://") else T + "-empty", "--resume", must_contain="no run_manifest"); check("resume without manifest is refused", ok, msg)

    print("\n-- 4. a fresh run invalidates old markers")
    clear(T); run(T)                                   # complete run, 3 markers
    check("3 markers after complete run", len(markers(T)) == 3)
    check("crash in a fresh run with other settings", crash_in_third_month(T, "--dup-rate", "0.03"))
    check("old markers were cleared (only this run's 2 remain)", len(markers(T)) == 2, str(markers(T)))
    ok, msg = refused(T, "--resume", must_contain="dup_rate"); check("resume with the ORIGINAL settings is now refused", ok, msg)
    run(T, "--resume", "--dup-rate", "0.03")
    check("resume with the new settings completes", report(T)["resume"]["months_generated"] == ["2025-07"] and report(T)["duplicate_rate"] > 0.025)

    print("\nRESULT:", "ALL RESUME CHECKS PASSED" if not FAILS else f"{len(FAILS)} FAILED: {FAILS}")
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()
