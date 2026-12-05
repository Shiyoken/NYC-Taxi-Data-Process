"""PyFlink DataStream job for NYC rideshare real-time zone features.

Run inside the Flink JobManager container:
    docker exec nyc-flink-jobmanager flink run -d -py /opt/flink/usrlib/zone_realtime_features.py -- --mode baseline
    docker exec nyc-flink-jobmanager flink run -d -py /opt/flink/usrlib/zone_realtime_features.py -- --mode lateness --start-from latest
    docker exec nyc-flink-jobmanager flink run -d -py /opt/flink/usrlib/zone_realtime_features.py -- --mode dedup --start-from latest
    docker exec nyc-flink-jobmanager flink run -d -py /opt/flink/usrlib/zone_realtime_features.py -- --mode window --start-from latest
"""
from __future__ import annotations

import argparse
import json
from typing import Iterable

from pyflink.common import Duration, SimpleStringSchema, Time, Types, WatermarkStrategy
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import (
    KeyedProcessFunction,
    OutputTag,
    ProcessWindowFunction,
    RuntimeContext,
    StreamExecutionEnvironment,
)
from pyflink.datastream.connectors import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor
from pyflink.datastream.window import (
    TimeWindow,
    TumblingEventTimeWindows,
    TumblingProcessingTimeWindows,
)

from flink_jobs.helpers import aggregate_zone_window, parse_trip_event
from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_DLQ,
    KAFKA_TOPIC_FEATURES,
    KAFKA_TOPIC_RAW,
)


class PickupTimestampAssigner(TimestampAssigner):
    """Extracts Event Time (pickup_ts_ms) from each Trip Event dict."""

    def extract_timestamp(self, value: dict, record_timestamp: int) -> int:
        return int(value["pickup_ts_ms"])


class TripDeduplicator(KeyedProcessFunction):
    """Drops Duplicate Retries per trip_id using keyed ValueState with a bounded TTL."""

    def __init__(self, ttl_hours: int = 2):
        self.ttl_hours = ttl_hours
        self.seen_state = None

    def open(self, runtime_context: RuntimeContext):
        ttl_config = (
            StateTtlConfig.new_builder(Time.hours(self.ttl_hours))
            .update_ttl_on_create_and_write()
            .never_return_expired()
            .build()
        )
        desc = ValueStateDescriptor("seen_trip", Types.BOOLEAN())
        desc.enable_time_to_live(ttl_config)
        self.seen_state = runtime_context.get_state(desc)

    def process_element(self, value: dict, ctx: KeyedProcessFunction.Context):
        if self.seen_state.value() is None:
            self.seen_state.update(True)
            yield value


class ZoneWindowAggregator(ProcessWindowFunction[dict, str, int, TimeWindow]):
    """Emits one JSON aggregate per pickup zone whenever a window triggers."""

    def __init__(self, mode: str):
        self.mode = mode

    def process(
        self,
        key: int,
        context: ProcessWindowFunction.Context[TimeWindow],
        elements: Iterable[dict],
    ) -> Iterable[str]:
        w = context.window()
        yield aggregate_zone_window(key, w.start, w.end, elements, mode=self.mode)


def _build_kafka_sink(bootstrap: str, topic: str) -> KafkaSink:
    # shortcut: value-only SimpleStringSchema in PyFlink DataStream; upgrade to Kafka Table API or Java KeyedSerializationSchema when wiring Redis sink for per-zone key partitioning
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )


def run_job(
    mode: str,
    bootstrap: str,
    input_topic: str,
    output_topic: str,
    dlq_topic: str,
    group_id: str,
    parallelism: int,
    start_from: str,
    window_sec: int,
    watermark_buffer_sec: int,
    allowed_lateness_sec: int,
    idle_timeout_sec: int,
    dedup_ttl_hours: int,
):
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(parallelism)
    env.get_config().set_auto_watermark_interval(100)

    offsets = (
        KafkaOffsetsInitializer.latest()
        if start_from == "latest"
        else KafkaOffsetsInitializer.earliest()
    )
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(bootstrap)
        .set_topics(input_topic)
        .set_group_id(group_id)
        .set_starting_offsets(offsets)
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    raw_stream = env.from_source(source, WatermarkStrategy.no_watermarks(), "kafka_trips_raw")
    parsed = raw_stream.map(parse_trip_event).filter(lambda ev: ev is not None)

    if mode == "baseline":
        # Baseline deliberately uses Processing Time with no deduplication or allowed lateness
        windowed = (
            parsed.key_by(lambda ev: int(ev["zone_id"]), key_type=Types.INT())
            .window(TumblingProcessingTimeWindows.of(Time.seconds(window_sec)))
            .process(ZoneWindowAggregator(mode=mode), output_type=Types.STRING())
        )
    else:
        # PyFlink 1.19 bug: with_idleness() returns a new WatermarkStrategy without _timestamp_assigner, so call it BEFORE with_timestamp_assigner()
        wm_strategy = (
            WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(watermark_buffer_sec))
            .with_idleness(Duration.of_seconds(idle_timeout_sec))
            .with_timestamp_assigner(PickupTimestampAssigner())
        )
        stream = parsed.assign_timestamps_and_watermarks(wm_strategy)

        if mode in ("dedup", "window"):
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

        late_dlq = windowed.get_side_output(late_tag).map(
            lambda ev: json.dumps(ev), output_type=Types.STRING()
        )
        late_dlq.sink_to(_build_kafka_sink(bootstrap, dlq_topic)).name("kafka_trips_late_dlq")

    windowed.sink_to(_build_kafka_sink(bootstrap, output_topic)).name("kafka_feat_zone_realtime")
    env.execute(f"nyc_rideshare_zone_features_{mode}")


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", default="baseline", choices=["baseline", "lateness", "dedup", "window"])
    ap.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP_SERVERS)
    ap.add_argument("--input-topic", default=KAFKA_TOPIC_RAW)
    ap.add_argument("--output-topic", default=KAFKA_TOPIC_FEATURES)
    ap.add_argument("--dlq-topic", default=KAFKA_TOPIC_DLQ)
    ap.add_argument("--group-id", default=None, help="Defaults to flink-zone-rt-<mode>")
    ap.add_argument("--parallelism", type=int, default=3)
    ap.add_argument("--start-from", default="earliest", choices=["earliest", "latest"])
    ap.add_argument("--window-sec", type=int, default=15, help="Baseline processing-time window in seconds")
    ap.add_argument("--watermark-buffer-sec", type=int, default=120)
    ap.add_argument("--allowed-lateness-sec", type=int, default=900)
    ap.add_argument("--idle-timeout-sec", type=int, default=5)
    ap.add_argument("--dedup-ttl-hours", type=int, default=2)
    return ap.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    run_job(
        mode=args.mode,
        bootstrap=args.bootstrap,
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        dlq_topic=args.dlq_topic,
        group_id=args.group_id or f"flink-zone-rt-{args.mode}",
        parallelism=args.parallelism,
        start_from=args.start_from,
        window_sec=args.window_sec,
        watermark_buffer_sec=args.watermark_buffer_sec,
        allowed_lateness_sec=args.allowed_lateness_sec,
        idle_timeout_sec=args.idle_timeout_sec,
        dedup_ttl_hours=args.dedup_ttl_hours,
    )
