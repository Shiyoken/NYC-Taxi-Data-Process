"""Checks a generated dept-source folder against the rules the generator promises.

    python -m tests.validate --out data/dept-source            # output checks
    python -m tests.validate --out out_a --determinism "<generator args>"   # also run twice and compare hashes
"""
import argparse, collections, glob, hashlib, json, os, shutil, subprocess, sys, uuid
from pathlib import Path
import pyarrow as pa, pyarrow.compute as pc, pyarrow.csv as pacsv, pyarrow.parquet as pq

FAILS = []
def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  [{detail}]" if detail else ""))
    if not ok: FAILS.append(name)

def hash_dir(root):
    h = hashlib.sha256()
    for f in sorted(glob.glob(f"{root}/**/*", recursive=True)):
        if f.endswith((".csv", ".parquet", ".json")) and not f.endswith("config_used.json"):
            rel_path = os.path.relpath(f, root).replace("\\", "/")
            h.update(rel_path.encode()); h.update(open(f, "rb").read())
    return h.hexdigest()[:16]

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--determinism")
    a = ap.parse_args(); root = a.out
    rep = json.load(open(f"{root}/_truth/stats_report.json"))
    months = sorted(rep["schema_versions"])
    tabs = {m: [(Path(f).name, pacsv.read_csv(f)) for f in sorted(glob.glob(f"{root}/trips/year_month={m}/*.csv"))] for m in months}

    # 1 headers follow the schema version
    hdr = {m: tabs[m][0][1].column_names for m in months}
    check("all files of a month share one header", all(t.column_names == hdr[m] for m in months for _, t in tabs[m]))
    for m in months:
        v = rep["schema_versions"][m]
        has_cbd, has_tip_new, has_aar = "cbd_congestion_fee" in hdr[m], "tip_amount" in hdr[m], "access_a_ride_flag" in hdr[m]
        check(f"{m} header matches schema v{v}", has_tip_new == (v >= 3) and has_aar == (v < 3) and (has_cbd or v == 1) , f"cbd={has_cbd} tip_amount={has_tip_new} access_a_ride={has_aar}")

    # 2 trip ids
    ids = [x for m in months for _, t in tabs[m] for x in t["trip_id"].to_pylist()]
    truth = sum(pq.read_table(f).num_rows for f in glob.glob(f"{root}/_truth/duplicates_*.parquet"))
    check("trip_ids are UUID v4", all(uuid.UUID(x).version == 4 for x in ids[:20000]))
    check("rows - distinct trip_ids == duplicates in truth log", len(ids) - len(set(ids)) == truth == rep["rows_duplicate"], f"{len(ids)-len(set(ids))} / {truth}")
    check("unique rows == distinct trip_ids", len(set(ids)) == rep["rows_unique"])

    # 3 duplicates are exact copies
    bad = 0
    for m in months:
        if len({tuple(t.column_names) for _, t in tabs[m]}) != 1: continue
        big = pa.concat_tables([t for _, t in tabs[m]])
        vc = pc.value_counts(big["trip_id"])
        dup_tids = vc.filter(pc.greater(vc.field("counts"), 1)).field("values")
        if len(dup_tids) == 0:
            continue
        sub = big.filter(pc.is_in(big["trip_id"], dup_tids))
        cols = {c: sub[c].to_pylist() for c in sub.column_names}
        seen = collections.defaultdict(set)
        for i, tid in enumerate(cols["trip_id"]):
            seen[tid].add(tuple(cols[c][i] for c in sub.column_names))
        bad += sum(len(v) > 1 for v in seen.values())
    check("duplicates are exact copies", bad == 0, f"{bad} differing")

    # 4 referential + business rules
    riders = pq.read_table(f"{root}/riders/riders.parquet"); snap = pq.read_table(f"{root}/drivers/drivers_snapshot_initial.parquet")
    rset = set(riders["rider_id"].to_pylist()); dlic = dict(zip(snap["driver_id"].to_pylist(), snap["hvfhs_license_num"].to_pylist()))
    orphan_r = orphan_d = lic_bad = 0; known_codes = set(dlic.values())
    for m in months:
        for _, t in tabs[m]:
            for r, d, l in zip(t["rider_id"].to_pylist(), t["driver_id"].to_pylist(), t["hvfhs_license_num"].to_pylist()):
                orphan_r += r not in rset; orphan_d += d not in dlic; lic_bad += (l in known_codes) and dlic.get(d) != l   # unknown company codes are borrowed from the first pool, by design
    check("no orphan rider_id / driver_id", orphan_r == orphan_d == 0, f"{orphan_r}/{orphan_d}")
    check("driver company == trip company (companies with a pool)", lic_bad == 0, f"{lic_bad} mismatches; {rep['unknown_license_rows']} unique trips use an unknown company code")
    first_pickup = min(pc.min(t["pickup_datetime"]).as_py() for _, t in (x for m in months for x in tabs[m]))
    check("rider signup / driver onboard before first trip", pc.max(riders["signup_date"]).as_py() < first_pickup.date() and pc.max(snap["onboard_date"]).as_py() < first_pickup.date())
    check("rider_id format R+8 digits", all(len(x) == 9 and x[0] == "R" for x in riders["rider_id"].to_pylist()[:5000]))
    check("home-zone rule ~70% (non-business)", 0.65 < rep["home_zone_match_share_non_business"] < 0.78, str(rep["home_zone_match_share_non_business"]))
    check("duplicate rate near config", abs(rep["duplicate_rate"] - json.load(open(f"{root}/_truth/config_used.json"))["dup_rate"]) < 0.005, str(rep["duplicate_rate"]))

    # 5 SCD2 expectation from the snapshots
    ch = pq.read_table(f"{root}/_truth/driver_changes.parquet")
    snaps = sorted(glob.glob(f"{root}/drivers/drivers_snapshot_20*.parquet"))
    distinct, prev = snap.num_rows, snap
    for f in snaps:
        cur = pq.read_table(f)
        distinct += sum(1 for x, y in zip(prev["updated_at"].to_pylist(), cur["updated_at"].to_pylist()) if x != y); prev = cur
    check("SCD2 rows rebuilt from snapshots == expected", distinct == rep["expected_dim_driver_scd2_rows"] == snap.num_rows + ch.num_rows, f"{distinct}")
    check("baseline drivers_snapshot_initial exists", len(glob.glob(f"{root}/drivers/drivers_snapshot_initial.parquet")) == 1)

    # 6 determinism
    if a.determinism:
        h1 = hash_dir(root); other = root.rstrip("/") + "_rerun"; shutil.rmtree(other, ignore_errors=True)
        args = a.determinism.split(); args[args.index("--out") + 1] = other
        r = subprocess.run([sys.executable, "-m", "generator.run_generator"] + args, capture_output=True, text=True)
        check("rerun with same seed gives identical files", r.returncode == 0 and h1 == hash_dir(other), f"{h1} vs {hash_dir(other) if r.returncode == 0 else r.stderr[-200:]}")
    print("\nRESULT:", "ALL CHECKS PASSED" if not FAILS else f"{len(FAILS)} FAILED: {FAILS}")
    sys.exit(1 if FAILS else 0)

if __name__ == "__main__":
    main()
