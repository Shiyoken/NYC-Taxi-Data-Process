"""Trip side of the generator: IDs, schema versions, duplicate injection, and one month of output."""
from __future__ import annotations
import time
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from generator.cfg import Cfg
from generator.population import World, fmt_id

DUP_SCHEMA = pa.schema([("trip_id", pa.string()), ("month", pa.string()), ("file", pa.string()), ("kind", pa.string())])


def make_trip_ids(rng: np.random.Generator, n: int) -> pa.Array:
    """Valid UUID v4 strings drawn from a SEEDED generator (uuid.uuid4() ignores seeds, so it is not reproducible)."""
    raw = np.frombuffer(rng.bytes(16 * n), dtype=np.uint8).reshape(n, 16).copy()
    raw[:, 6] = (raw[:, 6] & 0x0F) | 0x40   # version 4
    raw[:, 8] = (raw[:, 8] & 0x3F) | 0x80   # RFC 4122 variant
    h = raw.tobytes().hex()
    return pa.array([f"{h[i:i+8]}-{h[i+8:i+12]}-{h[i+12:i+16]}-{h[i+16:i+20]}-{h[i+20:i+32]}"
                     for i in range(0, 32 * n, 32)])


def schema_version(month: str, cfg: Cfg) -> int:
    return 1 if month < cfg.v2_start else (2 if month < cfg.v3_start else 3)


def apply_schema(tbl: pa.Table, version: int, rng: np.random.Generator) -> pa.Table:
    """v1/v2 come from the real seed (v2 has cbd_congestion_fee). v3 is synthetic drift:
    trip_time becomes a decimal, `tips` is renamed `tip_amount`, `access_a_ride_flag` is dropped."""
    if version >= 3:
        frac = pa.array(np.round(rng.random(tbl.num_rows), 1))               # CSV has no types: decimals = "double now"
        tt = pc.add(pc.cast(tbl["trip_time"], pa.float64()), frac)
        tbl = tbl.set_column(tbl.schema.get_field_index("trip_time"), "trip_time", tt)
        tbl = tbl.rename_columns(["tip_amount" if c == "tips" else c for c in tbl.column_names])
        tbl = tbl.select([c for c in tbl.column_names if c != "access_a_ride_flag"])
    return tbl


def write_dup_log(fs, root: str, month: str, dup_log: list):
    cols = list(zip(*dup_log)) if dup_log else [(), (), (), ()]
    tbl = pa.table([pa.array(c, pa.string()) for c in cols], schema=DUP_SCHEMA)
    with fs.open_output_stream(f"{root}/_truth/duplicates_{month}.parquet") as s:
        pq.write_table(tbl, s)


def _write_csv_with_retry(fs, path: str, tbl: pa.Table, retries: int = 5, delay_ms: int = 0):
    """Write a CSV via PyArrow fs, retrying on transient MinIO 503 SlowDown errors.

    MinIO returns HTTP 503 when the write request rate is too high. We back off
    exponentially (1 s, 2 s, 4 s, …) so the server can catch up.
    """
    if delay_ms > 0:
        time.sleep(delay_ms / 1000.0)
    for attempt in range(1, retries + 1):
        try:
            with fs.open_output_stream(path) as s:
                pacsv.write_csv(tbl, s)
            return
        except OSError as exc:
            msg = str(exc)
            # 503 SlowDown / SlowDownWrite = MinIO is throttling us — back off and retry
            is_slowdown = "503" in msg or "SlowDown" in msg or "SlowDownWrite" in msg or "reduce your request rate" in msg
            if is_slowdown and attempt < retries:
                wait = 2 ** attempt          # 2 s, 4 s, 8 s, 16 s, …
                print(f"  [WARN] MinIO 503 SlowDown on '{path}', retry {attempt}/{retries} in {wait}s…")
                time.sleep(wait)
            else:
                raise


def run_month(world: World, month: str, month_idx: int, seed_path, fs, root: str, stats: dict):
    """Reads one seed month in chunks and writes the 'department export' CSV files for it."""
    cfg = world.cfg
    version = schema_version(month, cfg)
    out_dir = f"{root}/trips/year_month={month}"
    fs.create_dir(out_dir, recursive=True)
    redeliver, dup_log, rows_read = [], [], 0
    pf = pq.ParquetFile(str(seed_path))
    # dev cap: keep a seeded UNIFORM sample of the month (not the first N rows, which could all be one company or day)
    keep_frac = min(1.0, cfg.max_rows_per_month / pf.metadata.num_rows) if cfg.max_rows_per_month else 1.0
    if version >= 2 and "cbd_congestion_fee" not in pf.schema_arrow.names:
        print(f"  [WARN] {month} is schema v{version} but the seed has no cbd_congestion_fee column")
    for b, rb in enumerate(pf.iter_batches(batch_size=cfg.batch_rows)):
        tbl = pa.Table.from_batches([rb])
        if keep_frac < 1.0:
            keep = np.random.default_rng([cfg.seed, 500 + month_idx, b]).random(tbl.num_rows) < keep_frac
            tbl = tbl.filter(pa.array(keep))
        n = tbl.num_rows; rows_read += n
        if n == 0:
            continue
        rng = np.random.default_rng([cfg.seed, 100 + month_idx, b])             # per-batch seed => reproducible
        pu = tbl["PULocationID"].to_numpy(zero_copy_only=False)
        lic = tbl["hvfhs_license_num"].to_numpy(zero_copy_only=False)
        rid, hot_mask = world.sample_riders(rng, pu)                            # PULocationID is NEVER modified
        did, unk = world.sample_drivers(rng, lic)
        tbl = tbl.add_column(0, "trip_id", make_trip_ids(rng, n))
        tbl = tbl.add_column(1, "rider_id", fmt_id("R", rid + 1))
        tbl = tbl.add_column(2, "driver_id", fmt_id("D", did + 1))
        tbl = apply_schema(tbl, version, rng)                                   # BEFORE duplicating => duplicates are exact copies
        # statistics over unique trips only
        stats["rider_counts"] += np.bincount(rid, minlength=cfg.n_riders)
        stats["driver_counts"] += np.bincount(did, minlength=world.n_drivers)
        stats["rows_unique"] += n; stats["unknown_license_rows"] += unk
        nh = ~hot_mask
        stats["home_match_num"] += int((world.rider_zone[rid[nh]] == pu[nh]).sum()); stats["home_match_den"] += int(nh.sum())
        # duplicates: same trip_id, same values
        dup_idx = np.flatnonzero(rng.random(n) < cfg.dup_rate)
        dup = tbl.take(pa.array(dup_idx))
        same = rng.random(len(dup_idx)) < cfg.dup_same_file_share
        part = f"part-{b:04d}.csv"
        dup_same = dup.filter(pa.array(same))
        redeliver.append(dup.filter(pa.array(~same)))
        dup_log += [(i, month, part, "same_file") for i in dup_same["trip_id"].to_pylist()]
        _write_csv_with_retry(fs, f"{out_dir}/{part}", pa.concat_tables([tbl, dup_same]),
                              retries=cfg.write_retries, delay_ms=cfg.write_delay_ms)
        stats["rows_dup"] += dup_same.num_rows
        print(f"  {month} batch {b}: {n:,} rows (+{dup_same.num_rows:,} duplicates)")
    if sum(t.num_rows for t in redeliver):
        red = pa.concat_tables(redeliver)
        _write_csv_with_retry(fs, f"{out_dir}/redelivery-0000.csv", red,
                              retries=cfg.write_retries, delay_ms=cfg.write_delay_ms)
        dup_log += [(i, month, "redelivery-0000.csv", "redelivery") for i in red["trip_id"].to_pylist()]
        stats["rows_dup"] += red.num_rows
    fs.create_dir(f"{root}/_truth", recursive=True)
    write_dup_log(fs, root, month, dup_log)
    stats["schema_versions"][month] = version
    stats["rows_by_month"][month] = rows_read
