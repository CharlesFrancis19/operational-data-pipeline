"""Local append-only log transport with Kafka-like semantics.

Used when no Kafka broker is reachable (e.g. this sandbox, whose network
stack breaks the JVM broker's protocol connections — see README). It models
the parts of Kafka this project relies on: named topics, keyed records,
monotonic offsets per topic, and consumer-group offset commits. Records are
stored as JSON lines in data/stream/<topic>/log.jsonl; the offset of a
record is its line number. The producer/consumer message logic is identical
for both transports — only the transport differs.
"""

from __future__ import annotations

import json
from pathlib import Path


class LocalProducer:
    def __init__(self, stream_dir: Path):
        self.stream_dir = stream_dir

    def _log_path(self, topic: str) -> Path:
        path = self.stream_dir / topic / "log.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def send(self, topic: str, key: str | None, value: dict) -> int:
        path = self._log_path(topic)
        offset = sum(1 for _ in path.open()) if path.exists() else 0
        record = {"offset": offset, "key": key, "value": value}
        with path.open("a") as fh:
            fh.write(json.dumps(record) + "\n")
        return offset

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass


class LocalConsumer:
    def __init__(self, stream_dir: Path, group_id: str, topic: str):
        self.stream_dir = stream_dir
        self.group_id = group_id
        self.topic = topic
        self._offset_path = stream_dir / ".offsets" / f"{group_id}__{topic}.json"
        self._next = self._load_offset()

    def _load_offset(self) -> int:
        if self._offset_path.exists():
            return int(json.loads(self._offset_path.read_text())["next_offset"])
        return 0

    def _commit(self) -> None:
        self._offset_path.parent.mkdir(parents=True, exist_ok=True)
        self._offset_path.write_text(json.dumps({"next_offset": self._next}))

    def poll_all(self) -> list[dict]:
        """Return every record from the committed offset, then commit."""
        path = self.stream_dir / self.topic / "log.jsonl"
        if not path.exists():
            return []
        records = []
        with path.open() as fh:
            for i, line in enumerate(fh):
                if i >= self._next:
                    records.append(json.loads(line))
        if records:
            self._next = records[-1]["offset"] + 1
            self._commit()
        return records

    def close(self) -> None:
        pass
