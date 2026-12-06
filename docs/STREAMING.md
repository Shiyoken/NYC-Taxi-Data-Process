# Real-Time Streaming Pipeline (Kafka + Apache Flink)

Real-time NYC HVFHV **Trip Event** pipeline built with **Kafka (KRaft)** and **Apache Flink 1.19 (PyFlink DataStream API)**, isolated behind `profiles: ["stream"]` in [docker-compose.yml](../docker-compose.yml) (with all persistent data under `D:/docker-data/`).

## 1. Architecture Overview

```text
[Held-out 2025-09 TLC Parquet + World(seed=42)]
        │
        ▼
generator/stream_producer.py  ──► data/stream/_truth/stream_stats.json (ground-truth oracle)
        │  JSON Trip Events (key = trip_id)
        ▼
Kafka (KRaft): trips_raw_events [3 partitions]
        │
        ▼
PyFlink DataStream (flink_jobs/zone_realtime_features.py, parallelism=3)
  ├─ Stage 1: Parse JSON + Event Time (pickup_ts_ms) + Watermark (120s OOO + 5s idleness)
  ├─ Stage 2: Keyed Deduplication (trip_id ValueState + 2h StateTtlConfig)
  └─ Stage 3: 15-min TumblingEventTimeWindows (key_by zone_id, 15m allowed_lateness)
        ├─► Kafka: feat_zone_realtime_15m [3 partitions]
        └─► Kafka: trips_late_dlq         [1 partition, expired side output]
```

See [GLOSSARY.md](../GLOSSARY.md) for canonical terms and [docs/adr/](adr/) for key trade-offs (`ADR-0001`..`ADR-0003`).

---

## 2. Online Data Generator

Implemented in [generator/stream_producer.py](../generator/stream_producer.py) using held-out `2025-09` data replayed at compressed speed (`--speed 120`–`180`, so 15-minute windows close in seconds):

| Problem Simulated | Configuration | Observed on 3,000-Trip Replay (`seed=42`) |
|---|---|---|
| **Duplicate Retries** | `dup_rate = 1.5%`, re-emitted `2–30s` later with identical `trip_id` | **35 duplicates** (`3,035` total Kafka messages) |
| **Late Arrivals** | `late_rate = 8%` (`65%` recoverable: delayed `3–12 min` past window end) | **128 recoverable late arrivals** |
| **Expired Events** | `late_rate = 8%` (`35%` expired: delayed `18–24 min` past window end) | **43 expired events** (expected in DLQ) |
| **Partition Balance** | Kafka key = `trip_id` (UUID v4) across 3 partitions | Partition 0: `1,035`, Partition 1: `1,051`, Partition 2: `949` |

Ground-truth counts (`unique_trips`, `duplicates_injected`, `expected_dlq_trip_ids`, `expected_zone_window_counts`) are written to `data/stream/_truth/stream_stats.json`.

---

## 3. Progressive Flink Optimization

Run each mode on `nyc-flink-jobmanager`:
```powershell
docker exec nyc-flink-jobmanager flink run -d -py /opt/flink/usrlib/zone_realtime_features.py -- --mode <baseline|lateness|dedup|window> --start-from latest
```

### Stage-by-Stage Results (`3,000` unique trips + `35` duplicates = `3,035` messages)

| Mode | Clock & Window | Dedup | DLQ (`trips_late_dlq`) | Key Observation |
|---|---|---|---|---|
| `baseline` | Processing Time (15s wall clock) | None | `0` | Bucketed `2025-09-01` rides under `2026-12-05` container wall clock; silently mixed late & duplicate rides into current buckets. |
| `lateness` | Event Time (`pickup_ts_ms`) + 120s OOO Watermark + 5s idleness + 15m `allowed_lateness` | None | `39` msgs (`38` unique, `1` dup) | Accurate `2025-09-01T00:00/00:15/00:30` windows; late arrivals updated buckets; expired rides quarantined to DLQ (still had 1 duplicate expired trip). |
| `dedup` | Same + `key_by(trip_id)` `ValueState` (2h `StateTtlConfig`) | **35/35 dropped** (`3,035 → 3,000`) | `34` msgs (`34` unique, **0 dups**) | Flink UI showed exact `3,035 → 3,000` drop across 3 subtasks; `683` emits across `572` zone-windows (`111` late re-fires). |
| `window` | Full 15-min pickup-zone feature vector (`trip_count`, `avg_fare`, `avg_trip_time_sec`, `avg_trip_miles`, `avg_wait_sec`) | **35/35 dropped** | `33` msgs (`33` unique, **0 dups**, 100% oracle overlap) | Settled windows `00:00` (`763/763`, diff `0`) and `00:15` (`755/758`, diff `-3`); `109+` late re-fires; passes `tests/validate_streaming.py --mode window`. |

### Flink UI & Kafka UI Evidence

![Baseline Flink UI](images/streaming/baseline_flink_ui.png)
*Baseline (`--mode baseline`): 2-box `TumblingProcessingTimeWindows` DAG receiving all `3,035` records with no watermark, no deduplication, and no DLQ.*

![Baseline Kafka Wall-Clock Bug](images/streaming/baseline_kafka_output.jpg)
*Baseline output in `feat_zone_realtime_15m`: `2025-09-01` rides are incorrectly bucketed under container wall-clock time (`"window_start": "2026-12-06T15:..."`).*

![Lateness Flink UI](images/streaming/lateness_flink_ui.png)
*Lateness mode (`--mode lateness`): switches to `TumblingEventTimeWindows` with `Low Watermark: 1756688277999` and adds the `kafka_trips_late_dlq` side-output sink.*

![Expired Trips in Kafka DLQ](images/streaming/lateness_dlq_kafka.jpg)
*`trips_late_dlq` topic in Kafka UI showing expired `2025-09-01` Trip Events quarantined safely outside the 15-minute grace period.*

![Full Pipeline Dedup & Window Flink UI](images/streaming/dedup_window_flink_ui.png)
*Full production mode (`--mode window`): 3-box DAG where `dedup_by_trip_id` (2h `StateTtlConfig`) drops exact `35/35` Duplicate Retries (`Records Received: 3,035` → `Records Sent: 3,000`) before Event-Time windowing.*

---

## 4. Window Processing Code & Explanation

Core Event-Time windowing in [flink_jobs/zone_realtime_features.py](../flink_jobs/zone_realtime_features.py):

```python
wm_strategy = (
    WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(watermark_buffer_sec))
    .with_idleness(Duration.of_seconds(idle_timeout_sec))
    .with_timestamp_assigner(PickupTimestampAssigner())
)
stream = parsed.assign_timestamps_and_watermarks(wm_strategy)

stream = (
    stream.key_by(lambda ev: str(ev["trip_id"]), key_type=Types.STRING())
    .process(TripDeduplicator(ttl_hours=dedup_ttl_hours), output_type=Types.PICKLED_BYTE_ARRAY())
    .name("dedup_by_trip_id")
)

late_tag = OutputTag("trips_late_dlq", Types.PICKLED_BYTE_ARRAY())
windowed = (
    stream.key_by(lambda ev: int(ev["zone_id"]), key_type=Types.INT())
    .window(TumblingEventTimeWindows.of(Time.minutes(15)))
    .allowed_lateness(allowed_lateness_sec * 1000)
    .side_output_late_data(late_tag)
    .process(ZoneWindowAggregator(mode=mode), output_type=Types.STRING())
)
```

- **`WatermarkStrategy` + `.with_idleness(5s)`:** Tracks `max(pickup_ts_ms) - 120s` per Kafka partition and excludes silent partitions from `min(WM0, WM1, WM2)` so windows never stall. *(In PyFlink 1.19, `.with_idleness()` must precede `.with_timestamp_assigner()` so the Python assigner is preserved.)*
- **`TripDeduplicator` (`ValueState` + 2h TTL):** Suppresses repeated `trip_id` deliveries before they can inflate either zone windows or DLQ while keeping memory bounded.
- **`TumblingEventTimeWindows(15m)` + `allowed_lateness(15m)` + `side_output_late_data`:** Groups rides into fixed 15-minute pickup-zone buckets, re-emits updated aggregates for **Late Arrivals** arriving within 15 minutes of `window_end`, purges state after `window_end + 15m`, and routes **Expired Events** to `trips_late_dlq`.

---

## 5. Automated Verification

```powershell
# Fast host unit tests (no Docker required)
.venv\Scripts\python -m tests.test_stream_producer

# End-to-end Kafka-to-Kafka validation against _truth/stream_stats.json
.venv\Scripts\python -m tests.validate_streaming --mode window
```
