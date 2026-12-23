"""Tests for the streaming path: event shapes and the local log transport."""

import json

from src.streaming.producer import iter_events
from src.streaming.transport import LocalConsumer, LocalProducer


def test_iter_events_are_json_serialisable():
    events = list(iter_events(30))
    assert events, "expected some events"
    for event in events:
        json.dumps(event)  # must not raise
        assert event["event_type"] in ("module_produced", "test_completed")
        assert event["module_id"]


def test_local_transport_offsets_and_group_commit(tmp_path):
    producer = LocalProducer(tmp_path)
    assert producer.send("t.topic", "k1", {"n": 1}) == 0
    assert producer.send("t.topic", "k2", {"n": 2}) == 1

    consumer = LocalConsumer(tmp_path, "g1", "t.topic")
    records = consumer.poll_all()
    assert [r["value"]["n"] for r in records] == [1, 2]
    # Offset committed: a fresh consumer in the same group sees nothing new.
    assert LocalConsumer(tmp_path, "g1", "t.topic").poll_all() == []
    # A different group still reads from the start.
    assert len(LocalConsumer(tmp_path, "g2", "t.topic").poll_all()) == 2
