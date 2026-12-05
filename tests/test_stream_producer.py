"""In-memory and seed dry-run checks for stream_producer and baseline Flink helpers.

Run from project root:
    python -m tests.test_stream_producer
"""
from __future__ import annotations

import json
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from flink_jobs.helpers import aggregate_zone_window, parse_trip_event
from generator.stream_producer import build_stream_schedule, main as producer_main


def _make_synthetic_events(n: int = 240) -> list[dict]:
    base_sec = int(datetime(2025, 9, 1, 10, 0, tzinfo=timezone.utc).timestamp())
    out = []
    for i in range(n):
        pu_sec = base_sec + i * 20  # 240 * 20s = 80 minutes of Event Time
        out.append({
            "trip_id": f"trip-{i:04d}",
            "rider_id": "R00000001",
            "driver_id": "D00000001",
            "zone_id": 132 if i % 2 == 0 else 161,
            "do_zone_id": 230,
            "pickup_datetime": datetime.fromtimestamp(pu_sec, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "pickup_ts_ms": pu_sec * 1000,
            "request_datetime": datetime.fromtimestamp(pu_sec - 120, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "trip_miles": 2.5,
            "trip_time_sec": 600.0,
            "base_passenger_fare": 18.0,
            "tips": 2.0,
        })
    return out


def test_schedule_and_truth_conservation():
    events = _make_synthetic_events(240)
    schedule, truth = build_stream_schedule(events, seed=42, dup_rate=0.05, late_rate=0.15, expired_share=0.4)

    assert truth["unique_trips"] == 240
    assert truth["total_messages_sent"] == 240 + truth["duplicates_injected"]
    assert len(schedule) == truth["total_messages_sent"]
    assert truth["duplicates_injected"] > 0
    assert truth["late_arrivals_expected"] > 0
    assert truth["expired_events_expected"] > 0

    window_sum = sum(truth["expected_zone_window_counts"].values())
    assert window_sum + truth["expired_events_expected"] == truth["unique_trips"], (
        f"Expected conservation: {window_sum} + {truth['expired_events_expected']} != {truth['unique_trips']}"
    )
    print("PASS test_schedule_and_truth_conservation")


def test_flink_helpers():
    assert parse_trip_event("not-json") is None
    assert parse_trip_event('{"trip_id": "1"}') is None
    ev = parse_trip_event(
        '{"trip_id": "t1", "zone_id": 132, "pickup_ts_ms": 1756720800000, '
        '"request_datetime": "2025-09-01T09:57:00Z", "base_passenger_fare": 15.0, '
        '"tips": 3.0, "trip_time_sec": 420, "trip_miles": 3.5}'
    )
    assert ev is not None
    out = json.loads(aggregate_zone_window(132, 1756720800000, 1756720815000, [ev, ev], mode="window"))
    assert out["zone_id"] == 132
    assert out["trip_count"] == 2
    assert out["total_fare"] == 36.0
    assert out["avg_wait_sec"] == 180.0
    assert out["avg_trip_miles"] == 3.5
    assert out["mode"] == "window"
    print("PASS test_flink_helpers")


def test_real_seed_dry_run():
    seed_path = Path("data/seed/fhvhv_tripdata_2025-09.parquet")
    if not seed_path.exists():
        print("SKIP test_real_seed_dry_run (seed file missing)")
        return
    with tempfile.TemporaryDirectory() as tmp:
        truth_file = Path(tmp) / "stream_stats.json"
        producer_main(["--dry-run", "--max-events", "1500", "--speed", "0", "--truth-out", str(truth_file)])
        truth = json.loads(truth_file.read_text(encoding="utf-8"))
        assert truth["unique_trips"] == 1500
        assert sum(truth["expected_zone_window_counts"].values()) + truth["expired_events_expected"] == 1500
    print("PASS test_real_seed_dry_run")


if __name__ == "__main__":
    test_schedule_and_truth_conservation()
    test_flink_helpers()
    test_real_seed_dry_run()
    print("ALL STREAMING UNIT CHECKS PASSED")
