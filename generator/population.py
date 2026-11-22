"""The simulated population: riders, drivers, and the rules for who takes which trip.

The real TLC data has no riders or drivers, so they are invented here ONCE and reused for every month.
"""
from __future__ import annotations
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from generator.cfg import Cfg

VEHICLE = np.array(["sedan", "suv", "ev"])
TIER = np.array(["standard", "gold", "platinum"])


def fmt_id(prefix: str, ints: np.ndarray) -> pa.Array:
    """R/D + 8 zero-padded digits, e.g. R00001234. Pure function of the index: stable, unique, no attributes inside."""
    s = pc.cast(pa.array(ints), pa.string())
    return pc.binary_join_element_wise(pa.scalar(prefix), pc.utf8_lpad(s, 8, "0"), pa.scalar(""))


def zone_weights_from_seed(paths: list) -> dict[int, float]:
    """How popular each pickup zone is in the real seed (zones 264/265 are 'unknown' and dropped)."""
    counts: dict[int, int] = {}
    for p in paths:
        col = pq.read_table(p, columns=["PULocationID"])["PULocationID"].to_numpy()
        z, c = np.unique(col, return_counts=True)
        for zi, ci in zip(z, c):
            counts[int(zi)] = counts.get(int(zi), 0) + int(ci)
    return {z: c for z, c in counts.items() if z not in (264, 265)}


class World:
    """Fixed dimension data. Built once, so every month references the same riders and drivers."""

    def __init__(self, cfg: Cfg, zone_weights: dict[int, float]):
        self.cfg = cfg
        r = np.random.default_rng([cfg.seed, 1])
        n = cfg.n_riders
        zones = np.array(sorted(zone_weights)); zw = np.array([zone_weights[z] for z in zones], float)
        self.rider_zone = r.choice(zones, size=n, p=zw / zw.sum())                    # home zone follows real popularity
        self.rider_w = np.minimum(r.lognormal(0, cfg.rider_sigma, n), cfg.rider_cap)  # activity level, capped
        self.hot = np.sort(r.choice(n, cfg.n_hot_riders, replace=False))              # business accounts (random positions)
        hw = 1 / np.arange(1, cfg.n_hot_riders + 1) ** cfg.hot_alpha
        self.hot_p = hw / hw.sum()
        self.global_cdf = np.cumsum(self.rider_w) / self.rider_w.sum()                # lookup table: weighted pick of any rider
        order = np.argsort(self.rider_zone, kind="stable")
        sz = self.rider_zone[order]
        self.zone_pools = {}                                                          # zone -> (rider indexes, cdf)
        for z in np.unique(sz):
            lo, hi = np.searchsorted(sz, z, "left"), np.searchsorted(sz, z, "right")
            ids = order[lo:hi]; w = self.rider_w[ids]
            self.zone_pools[int(z)] = (ids, np.cumsum(w) / w.sum())
        self.driver_pools, start = {}, 0                                              # company -> (first index, cdf)
        for code, cnt in cfg.driver_pools.items():
            w = r.lognormal(0, cfg.driver_sigma, cnt)
            self.driver_pools[code] = (start, np.cumsum(w) / w.sum())
            start += cnt
        self.n_drivers = start
        self.first_code = next(iter(cfg.driver_pools))

    def sample_riders(self, rng, pu: np.ndarray):
        """Pick a rider per trip: everyone -> 70% from the pickup zone -> ~8% business accounts. Never touches the zone."""
        n = len(pu)
        out = np.minimum(np.searchsorted(self.global_cdf, rng.random(n)), self.cfg.n_riders - 1)
        use_home = rng.random(n) < self.cfg.home_zone_p
        for z in np.unique(pu[use_home]):
            pool = self.zone_pools.get(int(z))
            if pool is None:
                continue
            m = use_home & (pu == z)
            ids, cdf = pool
            out[m] = ids[np.minimum(np.searchsorted(cdf, rng.random(m.sum())), len(ids) - 1)]
        hot_mask = rng.random(n) < self.cfg.hot_share                                  # business accounts book anywhere
        out[hot_mask] = self.hot[rng.choice(len(self.hot), hot_mask.sum(), p=self.hot_p)]
        return out, hot_mask

    def sample_drivers(self, rng, lic: np.ndarray):
        """Pick a driver from the trip's company pool (activity-weighted). Unknown company codes are counted."""
        out = np.empty(len(lic), dtype=np.int64)
        known = np.zeros(len(lic), bool)
        for code, (start, cdf) in self.driver_pools.items():
            m = lic == code
            known |= m
            if m.any():
                out[m] = start + np.minimum(np.searchsorted(cdf, rng.random(m.sum())), len(cdf) - 1)
        unk = ~known
        if unk.any():
            start, cdf = self.driver_pools[self.first_code]
            out[unk] = start + np.minimum(np.searchsorted(cdf, rng.random(unk.sum())), len(cdf) - 1)
        return out, int(unk.sum())


def _write_parquet(fs, path: str, table: pa.Table):
    with fs.open_output_stream(path) as s:
        pq.write_table(table, s)


def write_riders(world: World, fs, root: str):
    cfg, n = world.cfg, world.cfg.n_riders
    r = np.random.default_rng([cfg.seed, 2])
    signup = np.datetime64("2015-01-01") + r.integers(0, 3287, n).astype("timedelta64[D]")   # all BEFORE the trip range
    acct = np.full(n, "personal", dtype=object); acct[world.hot] = "business"
    tbl = pa.table({"rider_id": fmt_id("R", np.arange(1, n + 1)), "signup_date": pa.array(signup, pa.date32()),
                    "home_zone_id": pa.array(world.rider_zone, pa.int32()),
                    "membership_tier": r.choice(["none", "plus", "premium"], n, p=[.8, .15, .05]),
                    "preferred_company": r.choice(["HV0003", "HV0005"], n, p=[.75, .25]),
                    "account_type": pa.array(acct.tolist())})
    fs.create_dir(f"{root}/riders", recursive=True)
    _write_parquet(fs, f"{root}/riders/riders.parquet", tbl)


def write_drivers(world: World, months: list[str], fs, root: str) -> int:
    """Writes drivers_snapshot_initial + one snapshot per month (state at month end) + a truth log of every change.

    The snapshots are what SCD2 is built from later. Returns the number of logged changes.
    """
    cfg, n = world.cfg, world.n_drivers
    r = np.random.default_rng([cfg.seed, 3])
    lic = np.empty(n, dtype=object)
    for code, cnt in cfg.driver_pools.items():
        start = world.driver_pools[code][0]; lic[start:start + cnt] = code
    veh = r.integers(0, 3, n); tier = r.integers(0, 3, n)
    onboard = np.datetime64("2018-01-01") + r.integers(0, 2191, n).astype("timedelta64[D]")   # all before 2024
    upd = onboard.astype("datetime64[us]")
    ids = fmt_id("D", np.arange(1, n + 1))
    fs.create_dir(f"{root}/drivers", recursive=True); fs.create_dir(f"{root}/_truth", recursive=True)

    def snapshot(name: str):                                                   # writes the CURRENT driver state
        t = pa.table({"driver_id": ids, "hvfhs_license_num": pa.array(lic.tolist()),
                      "vehicle_type": VEHICLE[veh], "driver_tier": TIER[tier],
                      "onboard_date": pa.array(onboard, pa.date32()), "updated_at": pa.array(upd, pa.timestamp("us"))})
        _write_parquet(fs, f"{root}/drivers/{name}.parquet", t)

    snapshot("drivers_snapshot_initial")                                       # baseline BEFORE the first month's changes
    changes = []
    for m in months:
        mstart = np.datetime64(m + "-01", "us"); mend = np.datetime64(m + "-01", "M") + np.timedelta64(1, "M")
        span = int((mend.astype("datetime64[us]") - mstart) / np.timedelta64(1, "s"))
        pick = np.flatnonzero(r.random(n) < cfg.driver_change_rate)            # each driver changes at most once per month
        attr = r.integers(0, 2, len(pick))                                     # 0 = vehicle_type, 1 = driver_tier
        ts = mstart + r.integers(0, span, len(pick)).astype("timedelta64[s]")
        for i, a, t in zip(pick, attr, ts):
            arr, names = (veh, VEHICLE) if a == 0 else (tier, TIER)
            old = arr[i]; arr[i] = (old + r.integers(1, 3)) % 3                # always a DIFFERENT value
            upd[i] = t
            changes.append(("D%08d" % (int(i) + 1), str(t), "vehicle_type" if a == 0 else "driver_tier", str(names[old]), str(names[arr[i]])))
        snapshot(f"drivers_snapshot_{m}")
    cols = list(zip(*changes)) if changes else [(), (), (), (), ()]
    names = ["driver_id", "change_ts", "attribute", "old_value", "new_value"]
    _write_parquet(fs, f"{root}/_truth/driver_changes.parquet",
                   pa.table([pa.array(c, pa.string()) for c in cols], names=names))
    return len(changes)
