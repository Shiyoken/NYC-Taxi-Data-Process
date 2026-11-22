"""Generator settings. Every number that shapes a data problem lives here, so it can be documented and changed."""
from __future__ import annotations
from dataclasses import dataclass, field

# Population size per tier. Rule of thumb: roughly one rider per 20-40 trips over the whole range.
PRESETS = {
    "tiny": dict(n_riders=50_000, driver_pools={"HV0003": 800, "HV0005": 300, "HV0004": 50}, n_hot_riders=5, batch_rows=25_000),
    "S": dict(n_riders=1_000_000, driver_pools={"HV0003": 40_000, "HV0005": 15_000, "HV0004": 1_500}),
    "M": dict(n_riders=3_000_000, driver_pools={"HV0003": 60_000, "HV0005": 22_000, "HV0004": 2_500}),
    "L": dict(n_riders=10_000_000, driver_pools={"HV0003": 85_000, "HV0005": 30_000, "HV0004": 5_000}),
}


@dataclass
class Cfg:
    seed: int = 42
    n_riders: int = 1_000_000
    driver_pools: dict = field(default_factory=lambda: {"HV0003": 40_000, "HV0005": 15_000, "HV0004": 1_500})
    # --- skew: a few BUSINESS accounts take hot_share of all trips (top-k shares go into the stats report)
    n_hot_riders: int = 20
    hot_share: float = 0.08
    hot_alpha: float = 1.0
    # --- normal riders: capped lognormal activity, so no single person dominates
    rider_sigma: float = 0.8
    rider_cap: float = 20.0
    driver_sigma: float = 0.5
    home_zone_p: float = 0.70            # share of normal trips whose rider lives in the pickup zone
    # --- duplicates (exact copies, same trip_id)
    dup_rate: float = 0.02
    dup_same_file_share: float = 0.70    # rest is re-delivered in a separate file of the same month
    # --- SCD2 source: share of drivers changing vehicle_type or driver_tier each month
    driver_change_rate: float = 0.03
    # --- schema evolution by month: v1 -> v2 (real cbd_congestion_fee comes from the seed) -> v3 (synthetic)
    v2_start: str = "2025-01"
    v3_start: str = "2025-07"
    # --- processing
    batch_rows: int = 1_000_000
    max_rows_per_month: int | None = None   # dev shortcut: use a random sample of about N rows per month
    # --- MinIO write throttle: delay (ms) between batch writes + retries for 503 SlowDown errors
    write_delay_ms: int = 0                 # 0 = no delay; set 200-500 if MinIO returns 503 SlowDown
    write_retries: int = 5                  # number of retry attempts on transient write failures


def make_cfg(preset: str, **overrides) -> Cfg:
    values = {**PRESETS[preset], **{k: v for k, v in overrides.items() if v is not None}}
    return Cfg(**values)


def month_range(start: str, end: str) -> list[str]:
    y, m = map(int, start.split("-")); ey, em = map(int, end.split("-"))
    out = []
    while (y, m) <= (ey, em):
        out.append(f"{y}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out
