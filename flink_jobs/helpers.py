"""Pure-Python parsing and aggregation helpers shared by Flink jobs and host unit tests."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Iterable


def _iso_to_sec(iso_str: str | None) -> float | None:
    if not iso_str:
        return None
    try:
        return datetime.fromisoformat(iso_str.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def parse_trip_event(raw: str) -> dict | None:
    """Parse raw Kafka JSON into a Trip Event dict, returning None on malformed payloads."""
    try:
        ev = json.loads(raw)
        if "trip_id" not in ev or "zone_id" not in ev or "pickup_ts_ms" not in ev:
            return None
        return ev
    except (ValueError, TypeError):
        return None


def aggregate_zone_window(
    zone_id: int,
    win_start_ms: int,
    win_end_ms: int,
    events: Iterable[dict],
    mode: str,
) -> str:
    """Compute 15-minute pickup-zone metrics (demand, wait time, duration, fare) as JSON."""
    count = 0
    total_fare = 0.0
    total_duration = 0.0
    total_miles = 0.0
    total_wait = 0.0
    wait_count = 0

    for ev in events:
        count += 1
        total_fare += float(ev.get("base_passenger_fare", 0.0)) + float(ev.get("tips", 0.0))
        total_duration += float(ev.get("trip_time_sec", 0.0))
        total_miles += float(ev.get("trip_miles", 0.0))
        req_sec = _iso_to_sec(ev.get("request_datetime"))
        if req_sec is not None:
            wait = (float(ev["pickup_ts_ms"]) / 1000.0) - req_sec
            if wait >= 0:
                total_wait += wait
                wait_count += 1

    fmt = lambda ms: datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return json.dumps({
        "zone_id": int(zone_id),
        "window_start": fmt(win_start_ms),
        "window_end": fmt(win_end_ms),
        "trip_count": count,
        "total_fare": round(total_fare, 2),
        "avg_fare": round(total_fare / count, 2) if count else 0.0,
        "avg_trip_time_sec": round(total_duration / count, 2) if count else 0.0,
        "avg_trip_miles": round(total_miles / count, 2) if count else 0.0,
        "avg_wait_sec": round(total_wait / wait_count, 2) if wait_count else 0.0,
        "mode": mode,
    })
