"""Online Trip Event generator: replays a held-out TLC month to Kafka with duplicates and late arrivals.

Examples (run from project root):
    python -m generator.stream_producer --dry-run --max-events 2000
    python -m generator.stream_producer --month 2025-09 --max-events 5000 --speed 120
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from generator.cfg import PRESETS, make_cfg
from generator.population import World, fmt_id, zone_weights_from_seed
from generator.trips import apply_schema, make_trip_ids, schema_version
from src.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_RAW

from kafka import KafkaProducer
WINDOW_SEC = 900          # 15-minute Zone Window
WATERMARK_BUFFER_SEC = 120
ALLOWED_LATENESS_SEC = 900


def _to_epoch_sec(ts) -> float:
    if isinstance(ts, (int, float)):
        return float(ts)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.timestamp()


def _window_start_sec(epoch_sec: float) -> int:
    return int(epoch_sec // WINDOW_SEC) * WINDOW_SEC


def _iso_utc(epoch_sec: float) -> str:
    return datetime.fromtimestamp(epoch_sec, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

# Read the seed (data/seed/fhvhv_tripdata_2025-09.parquet) 
def load_trip_events(seed_path: Path, month: str, preset: str, max_events: int, seed: int) -> list[dict]:
    """Load a reproducible sample of Trip Events from seed Parquet and enrich with World IDs."""
    cfg = make_cfg(preset, seed=seed)
    pf = pq.ParquetFile(str(seed_path))
    tbl = next(pf.iter_batches(batch_size=max(max_events * 2, 10_000)))
    tbl = pa.Table.from_batches([tbl]).slice(0, max_events)

    # Sort by pickup_datetime -> Event time goes naturally from past -> present
    order = np.argsort(tbl["pickup_datetime"].to_numpy(zero_copy_only=False))
    tbl = tbl.take(pa.array(order))


    world = World(cfg, zone_weights_from_seed([seed_path]))
    rng = np.random.default_rng([seed, 900])
    n = tbl.num_rows
    pu = tbl["PULocationID"].to_numpy(zero_copy_only=False)
    lic = tbl["hvfhs_license_num"].to_numpy(zero_copy_only=False)
    rid, _ = world.sample_riders(rng, pu)
    did, _ = world.sample_drivers(rng, lic)

    tbl = tbl.add_column(0, "trip_id", make_trip_ids(rng, n))
    tbl = tbl.add_column(1, "rider_id", fmt_id("R", rid + 1))
    tbl = tbl.add_column(2, "driver_id", fmt_id("D", did + 1))
    tbl = apply_schema(tbl, schema_version(month, cfg), rng)

    cols = set(tbl.column_names)
    tip_col = "tip_amount" if "tip_amount" in cols else "tips"
    rows = tbl.to_pylist()
    events = []
    for r in rows:
        pu_dt = r["pickup_datetime"]
        req_dt = r["request_datetime"]
        events.append({
            "trip_id": r["trip_id"],
            "rider_id": r["rider_id"],
            "driver_id": r["driver_id"],
            "zone_id": int(r["PULocationID"]),
            "do_zone_id": int(r["DOLocationID"]),
            "pickup_datetime": _iso_utc(_to_epoch_sec(pu_dt)),
            "pickup_ts_ms": int(_to_epoch_sec(pu_dt) * 1000),
            "request_datetime": _iso_utc(_to_epoch_sec(req_dt)),
            "trip_miles": float(r["trip_miles"] or 0.0),
            "trip_time_sec": float(r["trip_time"] or 0.0),
            "base_passenger_fare": float(r["base_passenger_fare"] or 0.0),
            "tips": float(r.get(tip_col) or 0.0),
        })
    return events # Return the seed data with the wanted structured


def build_stream_schedule(
    events: list[dict],
    seed: int = 42,
    dup_rate: float = 0.015,
    late_rate: float = 0.08,
    expired_share: float = 0.35,
) -> tuple[list[tuple[float, str, dict]], dict]:
    """Schedule Trip Events with Duplicate Retries, Late Arrivals, and Expired Events.

    Returns (schedule, truth_stats) where schedule items are (emit_epoch_sec, kind, event_dict).
    """
    if not events:
        return [], {"unique_trips": 0, "total_messages_sent": 0}


    rng = np.random.default_rng(seed)
    max_pickup_sec = max(ev["pickup_ts_ms"] / 1000.0 for ev in events)
    scheduled: list[tuple[float, int, str, dict]] = []
    seq = 0
    dup_count = 0

    for ev in events:
        pu_sec = ev["pickup_ts_ms"] / 1000.0
        win_end = _window_start_sec(pu_sec) + WINDOW_SEC
        emit_sec = pu_sec
        kind = "normal"

        if rng.random() < late_rate:
            wants_expired = rng.random() < expired_share
            if wants_expired and win_end + 20 * 60 <= max_pickup_sec - WATERMARK_BUFFER_SEC:
                emit_sec = win_end + float(rng.uniform(18 * 60, 24 * 60))
                kind = "expired"
            elif win_end + 5 * 60 <= max_pickup_sec - WATERMARK_BUFFER_SEC:
                emit_sec = win_end + float(rng.uniform(3 * 60, 12 * 60))
                kind = "late"

        scheduled.append((emit_sec, seq, kind, ev))
        seq += 1

        if rng.random() < dup_rate:
            dup_delay = float(rng.uniform(2.0, 30.0))
            scheduled.append((emit_sec + dup_delay, seq, "duplicate", ev))
            seq += 1
            dup_count += 1

    scheduled.sort(key=lambda x: (x[0], x[1]))

    # Compute ground truth by simulating the exact monotonic watermark over the sorted stream
    seen_ids: set[str] = set()
    max_seen_pu = -1.0
    late_accepted_ids: list[str] = []
    dlq_ids: list[str] = []
    zone_window_counts: dict[str, int] = {}

    for _, _, kind, ev in scheduled:
        pu_sec = ev["pickup_ts_ms"] / 1000.0
        if pu_sec > max_seen_pu:
            max_seen_pu = pu_sec
        wm_sec = max_seen_pu - WATERMARK_BUFFER_SEC

        if ev["trip_id"] in seen_ids:
            continue
        seen_ids.add(ev["trip_id"])

        w_start = _window_start_sec(pu_sec)
        w_end = w_start + WINDOW_SEC
        if wm_sec >= w_end + ALLOWED_LATENESS_SEC:
            dlq_ids.append(ev["trip_id"])
        else:
            if wm_sec >= w_end:
                late_accepted_ids.append(ev["trip_id"])
            key = f"{ev['zone_id']}|{_iso_utc(w_start)}"
            zone_window_counts[key] = zone_window_counts.get(key, 0) + 1

    out_schedule = [(emit_sec, kind, ev) for emit_sec, _, kind, ev in scheduled]
    truth = {
        "unique_trips": len(events),
        "duplicates_injected": dup_count,
        "late_arrivals_expected": len(late_accepted_ids),
        "expired_events_expected": len(dlq_ids),
        "total_messages_sent": len(out_schedule),
        "expected_dlq_trip_ids": dlq_ids,
        "expected_zone_window_counts": zone_window_counts,
    } 
    return out_schedule, truth # add duplicate data

# Producer -> Kafka
# Dry run : Can run without connecting to Kafka
def publish_schedule(
    schedule: list[tuple[float, str, dict]],
    bootstrap: str,
    topic: str,
    speed: float,
    dry_run: bool,
) -> None:
    """Publish scheduled Trip Events to Kafka keyed by trip_id (or skip broker in dry-run)."""
    if dry_run or not schedule:
        return

    producer = KafkaProducer(
        bootstrap_servers=bootstrap.split(","),
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    prev_emit = schedule[0][0]
    try:
        for emit_sec, kind, ev in schedule:
            if speed > 0 and emit_sec > prev_emit:
                time.sleep((emit_sec - prev_emit) / speed)
            prev_emit = emit_sec
            payload = {**ev, "emitted_kind": kind}
            producer.send(topic, key=ev["trip_id"], value=payload) #event with same trip_id -> same partition
        producer.flush()
    finally:
        producer.close()


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--month", default="2025-09")
    ap.add_argument("--seed-dir", default="data/seed")
    ap.add_argument("--preset", default="tiny", choices=list(PRESETS))
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--max-events", type=int, default=3000)
    ap.add_argument("--speed", type=float, default=120.0, help="Replay speedup (0 = burst without sleeping)")
    ap.add_argument("--dup-rate", type=float, default=0.015)
    ap.add_argument("--late-rate", type=float, default=0.08)
    ap.add_argument("--expired-share", type=float, default=0.35)
    ap.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP_SERVERS)
    ap.add_argument("--topic", default=KAFKA_TOPIC_RAW)
    ap.add_argument("--truth-out", default="data/stream/_truth/stream_stats.json")
    ap.add_argument("--dry-run", action="store_true", help="Build schedule and write _truth stats without Kafka")
    return ap.parse_args(argv)


def main(argv=None):
    a = parse_args(argv)
    seed_path = Path(a.seed_dir) / f"fhvhv_tripdata_{a.month}.parquet"
    if not seed_path.exists():
        raise FileNotFoundError(f"Missing seed file: {seed_path}")

    events = load_trip_events(seed_path, a.month, a.preset, a.max_events, a.seed)
    schedule, truth = build_stream_schedule(
        events, seed=a.seed, dup_rate=a.dup_rate, late_rate=a.late_rate, expired_share=a.expired_share
    )
    truth["month"] = a.month
    truth["speed"] = a.speed

    truth_path = Path(a.truth_out)
    truth_path.parent.mkdir(parents=True, exist_ok=True)
    truth_path.write_text(json.dumps(truth, indent=2), encoding="utf-8")

    publish_schedule(schedule, a.bootstrap, a.topic, a.speed, a.dry_run)
    print(
        f"[stream_producer] month={a.month} unique={truth['unique_trips']} "
        f"dups={truth['duplicates_injected']} late={truth['late_arrivals_expected']} "
        f"expired={truth['expired_events_expected']} total={truth['total_messages_sent']} "
        f"dry_run={a.dry_run} truth={truth_path}"
    )


if __name__ == "__main__":
    main()
