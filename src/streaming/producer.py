"""Streaming producer: publish synthetic production events to a topic.

Events are drawn from the same generator as the batch pipeline so the
streaming path exercises identical record shapes. Two transports with
identical message logic:

  --transport kafka : a real broker via kafka-python (docker-compose
                      provides one; see README)
  --transport local : the file-backed append-only log transport in
                      transport.py (Kafka-like topics/offsets/consumer
                      groups), for environments where no JVM broker can
                      run — this is how the sandbox run was verified.

Usage: python -m src.streaming.producer [--events 300] [--transport kafka|local]
"""
from __future__ import annotations

import argparse
import json
import time

from ..generate_data import generate

TOPIC = "ops.production.events"


def iter_events(n_events: int):
    frames = generate(n_modules=max(50, n_events // 3))
    modules = frames["modules"].drop_duplicates("module_id")
    for _, row in modules.iterrows():
        yield {"event_type": "module_produced",
               "module_id": row["module_id"], "module_type": row["module_type"],
               "production_line": row["production_line"], "shift": row["shift"],
               "produced_at": str(row["produced_at"])}
    for _, row in frames["test_results"].head(n_events).iterrows():
        yield {"event_type": "test_completed", "test_id": row["test_id"],
               "module_id": row["module_id"], "test_type": row["test_type"],
               "result": row["result"], "tested_at": str(row["tested_at"])}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=300)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--transport", choices=["kafka", "local"], default="kafka")
    parser.add_argument("--rate", type=float, default=200.0,
                        help="max events per second")
    args = parser.parse_args()

    if args.transport == "kafka":
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"))
        send = lambda event: producer.send(TOPIC, value=event)
        finish = lambda: (producer.flush(), producer.close())
        delay = 1.0 / args.rate if args.rate > 0 else 0
    else:
        from ..config import STREAM_DIR
        from .transport import LocalProducer
        local = LocalProducer(STREAM_DIR)
        send = lambda event: local.send(TOPIC, event.get("module_id"), event)
        finish = local.close
        delay = 0

    sent = 0
    for event in iter_events(args.events):
        send(event)
        sent += 1
        if delay:
            time.sleep(delay)
    finish()
    print(f"produced {sent} events to {TOPIC} ({args.transport} transport)")


if __name__ == "__main__":
    main()
