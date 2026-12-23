"""Kafka consumer: land streamed production events into the bronze layer.

Reads the ops.production.events topic, appends events to a JSONL landing
file partitioned by event type, and stops after --max-events messages or
a poll timeout. Landing files can be promoted into the batch pipeline.

Usage: python -m src.streaming.consumer [--max-events 300]
"""
from __future__ import annotations

import argparse
import json
from collections import Counter

from ..config import BRONZE_DIR
from .producer import TOPIC

LANDING = BRONZE_DIR / "stream_events.jsonl"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-events", type=int, default=300)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--transport", choices=["kafka", "local"], default="kafka")
    parser.add_argument("--timeout-seconds", type=int, default=30)
    args = parser.parse_args()

    if args.transport == "kafka":
        from kafka import KafkaConsumer
        consumer = KafkaConsumer(
            TOPIC, bootstrap_servers=args.bootstrap,
            auto_offset_reset="earliest", enable_auto_commit=True,
            group_id="ops-pipeline-landing",
            consumer_timeout_ms=args.timeout_seconds * 1000,
            value_deserializer=lambda b: json.loads(b.decode("utf-8")))
        values = []
        for message in consumer:
            values.append(message.value)
            if len(values) >= args.max_events:
                break
        consumer.close()
    else:
        from ..config import STREAM_DIR
        from .transport import LocalConsumer
        local = LocalConsumer(STREAM_DIR, "ops-pipeline-landing", TOPIC)
        values = [r["value"] for r in local.poll_all()][: args.max_events]
        local.close()

    counts: Counter = Counter()
    with open(LANDING, "a", encoding="utf-8") as fh:
        for value in values:
            fh.write(json.dumps(value) + "\n")
            counts[value.get("event_type", "unknown")] += 1
    print(f"landed {sum(counts.values())} events -> {LANDING} ; by type: {dict(counts)} "
          f"({args.transport} transport)")


if __name__ == "__main__":
    main()
