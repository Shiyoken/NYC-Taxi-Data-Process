"""End-to-end streaming validator: compares Flink Kafka outputs against _truth/stream_stats.json.

Examples (run from project root):
    python -m tests.validate_streaming --mode baseline
    python -m tests.validate_streaming --mode window
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition

from src.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_DLQ, KAFKA_TOPIC_FEATURES


def read_topic(bootstrap: str, topic: str, timeout_ms: int = 2500) -> list[dict]:
    """Deterministically read all messages currently committed in a Kafka topic up to its end offsets."""
    consumer = KafkaConsumer(bootstrap_servers=bootstrap.split(","), consumer_timeout_ms=timeout_ms)
    try:
        parts = consumer.partitions_for_topic(topic) or set()
        if not parts:
            return []
        tps = [TopicPartition(topic, p) for p in sorted(parts)]
        consumer.assign(tps)
        consumer.seek_to_beginning(*tps)
        begin_offsets = consumer.beginning_offsets(tps)
        end_offsets = consumer.end_offsets(tps)
        remaining = {tp: off for tp, off in end_offsets.items() if off > begin_offsets[tp]}
        msgs: list[dict] = []
        while remaining:
            batch = consumer.poll(timeout_ms=1000)
            if not batch:
                break
            for tp, records in batch.items():
                for rec in records:
                    msgs.append(json.loads(rec.value.decode("utf-8")))
                    if rec.offset + 1 >= remaining.get(tp, 0):
                        remaining.pop(tp, None)
        return msgs
    finally:
        consumer.close()


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", required=True, choices=["baseline", "lateness", "dedup", "window"])
    ap.add_argument("--truth", default="data/stream/_truth/stream_stats.json")
    ap.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP_SERVERS)
    ap.add_argument("--features-topic", default=KAFKA_TOPIC_FEATURES)
    ap.add_argument("--dlq-topic", default=KAFKA_TOPIC_DLQ)
    ap.add_argument("--dlq-skip", type=int, default=0, help="Skip N older DLQ messages from earlier runs")
    args = ap.parse_args(argv)

    truth = json.loads(Path(args.truth).read_text(encoding="utf-8"))
    feats = [m for m in read_topic(args.bootstrap, args.features_topic) if m.get("mode") == args.mode]
    dlq = read_topic(args.bootstrap, args.dlq_topic)[args.dlq_skip:]

    latest: dict[tuple[int, str], dict] = {}
    for m in feats:
        key = (int(m["zone_id"]), m["window_start"])
        # Without per-zone Kafka key, multi-partition reads can see an older emit after a late re-fire; keep highest count
        if key not in latest or m["trip_count"] >= latest[key]["trip_count"]:
            latest[key] = m

    emitted_windows = sorted({ws for _, ws in latest})
    settled_windows = emitted_windows[:-1] if len(emitted_windows) >= 2 else emitted_windows
    late_refires = len(feats) - len(latest)
    actual_settled_sum = sum(m["trip_count"] for (_, ws), m in latest.items() if ws in settled_windows)

    oracle_windows = truth["expected_zone_window_counts"]
    oracle_settled_sum = sum(
        cnt for k, cnt in oracle_windows.items() if k.split("|")[1] in settled_windows
    )

    dlq_ids = [m["trip_id"] for m in dlq]
    dlq_unique = set(dlq_ids)
    expected_dlq = set(truth["expected_dlq_trip_ids"])
    dlq_overlap = len(dlq_unique & expected_dlq)

    print(f"=== Streaming Validation: mode={args.mode} ===")
    print(f"  Feature emits   : {len(feats)} ({len(latest)} distinct zone-windows, {late_refires} late re-fires)")
    print(f"  Window starts   : {emitted_windows[:5]}{' ...' if len(emitted_windows) > 5 else ''}")
    print(f"  Settled trips   : actual={actual_settled_sum} vs oracle={oracle_settled_sum} (windows={settled_windows})")
    print(f"  DLQ messages    : total={len(dlq)}, unique={len(dlq_unique)}, overlap_with_oracle={dlq_overlap}/{len(expected_dlq)}")

    fails: list[str] = []

    def check(name: str, ok: bool, detail: str = ""):
        print(("  PASS " if ok else "  FAIL ") + name + (f" [{detail}]" if detail else ""))
        if not ok:
            fails.append(name)

    check("non_empty_features", len(feats) > 0, f"count={len(feats)}")

    if args.mode == "baseline":
        # Baseline is expected to use wall-clock processing time (not 2025-09 event time)
        check("baseline_uses_processing_time", any(not ws.startswith(truth["month"]) for ws in emitted_windows))
    else:
        check("event_time_windows_match_month", all(ws.startswith(truth["month"]) for ws in emitted_windows))
        check("late_refires_observed", late_refires > 0, f"refires={late_refires}")
        check("dlq_receives_expired_events", dlq_overlap > 0, f"overlap={dlq_overlap}")
        check("dlq_precision_100pct", dlq_overlap == len(dlq_unique), f"{dlq_overlap}/{len(dlq_unique)}")

    if args.mode in ("dedup", "window"):
        check("zero_duplicates_in_dlq", len(dlq) == len(dlq_unique), f"dups={len(dlq) - len(dlq_unique)}")
        # Multi-partition watermark can accept a few borderline expired events (<15) into settled windows
        diff = abs(actual_settled_sum - oracle_settled_sum)
        check("settled_trip_sum_matches_oracle", diff <= 15, f"diff={diff}")

    if args.mode == "window":
        has_wait = all("avg_wait_sec" in m and m["avg_wait_sec"] >= 0 for m in latest.values())
        has_miles = all("avg_trip_miles" in m and m["avg_trip_miles"] >= 0 for m in latest.values())
        check("window_wait_and_miles_features", has_wait and has_miles)

    if fails:
        print(f"VALIDATION FAILED ({len(fails)} checks): {fails}")
        sys.exit(1)
    print(f"ALL STREAMING CHECKS PASSED FOR MODE={args.mode}")


if __name__ == "__main__":
    main()
