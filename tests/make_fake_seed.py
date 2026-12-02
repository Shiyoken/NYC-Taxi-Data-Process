import numpy as np, pyarrow as pa, pyarrow.parquet as pq, os
os.makedirs("data/seed_fake", exist_ok=True)
def fake(month, n, cbd, seed):
    r = np.random.default_rng(seed)
    base = np.datetime64(month + "-01", "s")
    req = base + np.sort(r.integers(0, 28*86400, n)).astype("timedelta64[s]")
    onscene = req + r.integers(60, 600, n).astype("timedelta64[s]")
    pick = onscene + r.integers(30, 240, n).astype("timedelta64[s]")
    tt = r.integers(240, 3000, n)
    drop = pick + tt.astype("timedelta64[s]")
    zones = np.array([161,237,132,138,230,79,48,186,236,142,68,90,249,114,13,264,265])
    zp = np.array([8,7,9,3,6,5,5,5,5,5,4,4,4,3,2,.3,.2]); zp = zp/zp.sum()
    cols = {
     "hvfhs_license_num": r.choice(["HV0003","HV0005","HV0004"], n, p=[.72,.25,.03]),
     "dispatching_base_num": r.choice(["B03404","B03406"], n),
     "originating_base_num": r.choice(["B03404","B03406"], n),
     "request_datetime": req, "on_scene_datetime": onscene, "pickup_datetime": pick, "dropoff_datetime": drop,
     "PULocationID": r.choice(zones, n, p=zp).astype("int32"), "DOLocationID": r.choice(zones[:-2], n).astype("int32"),
     "trip_miles": np.round(r.gamma(2, 1.8, n), 2), "trip_time": tt.astype("int64"),
     "base_passenger_fare": np.round(r.gamma(3, 8, n), 2), "tolls": np.zeros(n), "bcf": np.round(r.random(n), 2),
     "sales_tax": np.round(r.random(n)*3, 2), "congestion_surcharge": r.choice([0., 2.75], n),
     "airport_fee": r.choice([0., 2.5], n, p=[.95, .05]), "tips": np.round(r.choice([0., 2., 5.], n), 2),
     "driver_pay": np.round(r.gamma(3, 6, n), 2),
     "shared_request_flag": np.full(n, "N"), "shared_match_flag": np.full(n, "N"),
     "access_a_ride_flag": np.full(n, " "), "wav_request_flag": np.full(n, "N"), "wav_match_flag": np.full(n, "N"),
    }
    if cbd: cols["cbd_congestion_fee"] = np.where(r.random(n) < .3, 1.5, 0.).astype(float)
    t = pa.table({k: (pa.array(v, pa.timestamp("us")) if k.endswith("datetime") else pa.array(v)) for k, v in cols.items()})
    pq.write_table(t, f"data/seed_fake/fhvhv_tripdata_{month}.parquet")
for i, (m, cbd) in enumerate([("2024-12", False), ("2025-01", True), ("2025-07", True)]):
    fake(m, 60_000, cbd, 10 + i)
print(os.listdir("data/seed_fake"))
