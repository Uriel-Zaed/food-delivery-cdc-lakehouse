"""Reading and interpreting Debezium change events.

A Debezium event value is an *envelope*:

    {"before": {...} | null, "after": {...} | null, "op": "c|u|d|r",
     "source": {"lsn": ..., "txId": ..., "ts_ms": ..., "table": ...}, "ts_ms": ...}

* ``c`` create, ``u`` update, ``d`` delete, ``r`` read (a row from the initial snapshot).
* After a ``d`` comes a *tombstone*: same key, value = null. On a compacted topic it tells
  Kafka it may drop every earlier event for that key.
* The message key is the row's primary key, so all events of one row land in the same partition,
  in order. That per-key ordering is what makes replaying the topic reproduce the table.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from cdc_tools.settings import CdcSettings


@dataclass
class ChangeEvent:
    topic: str
    partition: int
    offset: int
    key: dict[str, Any] | None
    value: dict[str, Any] | None  # None = tombstone

    @property
    def op(self) -> str:
        return "tombstone" if self.value is None else self.value["op"]

    @property
    def table(self) -> str:
        return self.topic.rsplit(".", 1)[-1]


class EventReader:
    def __init__(self, settings: CdcSettings) -> None:
        self.s = settings
        self.registry = SchemaRegistryClient({"url": settings.schema_registry_url})
        self._deser = AvroDeserializer(self.registry)

    def consumer(self, *, from_beginning: bool) -> Consumer:
        return Consumer(
            {
                "bootstrap.servers": self.s.bootstrap_servers,
                # A throwaway group: these tools never commit offsets.
                "group.id": f"cdc-tools-{uuid.uuid4().hex[:8]}",
                "auto.offset.reset": "earliest" if from_beginning else "latest",
                "enable.auto.commit": False,
            }
        )

    def decode(self, msg: Any) -> ChangeEvent:
        topic = msg.topic()
        key = (
            self._deser(msg.key(), SerializationContext(topic, MessageField.KEY))
            if msg.key()
            else None
        )
        value = (
            self._deser(msg.value(), SerializationContext(topic, MessageField.VALUE))
            if msg.value() is not None
            else None
        )
        return ChangeEvent(topic, msg.partition(), msg.offset(), key, value)

    def read_all(self, topic: str, timeout_s: float = 60) -> Iterator[ChangeEvent]:
        """Every event currently in ``topic``, from offset 0 to the high watermark of each partition."""
        c = self.consumer(from_beginning=True)
        try:
            meta = c.list_topics(topic, timeout=10).topics[topic]
            if meta.error is not None:
                raise RuntimeError(f"topic {topic}: {meta.error}")
            ends: dict[int, int] = {}
            assignment = []
            for p in meta.partitions:
                low, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                if high > low:
                    ends[p] = high
                    assignment.append(TopicPartition(topic, p, low))
            if not assignment:
                return
            c.assign(assignment)
            remaining = dict(ends)
            last_progress = time.monotonic()
            while remaining:
                msg = c.poll(1.0)
                if msg is None:
                    if time.monotonic() - last_progress > timeout_s:
                        raise TimeoutError(f"stalled reading {topic}; still missing {remaining}")
                    continue
                last_progress = time.monotonic()
                if msg.error():
                    raise RuntimeError(msg.error())
                yield self.decode(msg)
                if msg.offset() + 1 >= remaining.get(msg.partition(), 0):
                    remaining.pop(msg.partition(), None)
        finally:
            c.close()


def fold(events: Iterable[ChangeEvent], key_fields: list[str]) -> dict[tuple, dict[str, Any]]:
    """Replay change events into current state: what the table looks like now.

    This is exactly what the silver layer will do in Phase 3 with MERGE INTO.
    """
    state: dict[tuple, dict[str, Any]] = {}
    for e in events:
        if e.value is None:
            continue  # tombstone: the preceding 'd' event already removed the row
        op = e.value["op"]
        if op in ("c", "r", "u"):
            row = e.value["after"]
            state[tuple(row[k] for k in key_fields)] = row
        elif op == "d":
            row = e.value["before"]
            state.pop(tuple(row[k] for k in key_fields), None)
    return state


def normalize(value: Any) -> Any:
    """Make a Postgres value and its Debezium/Avro encoding comparable."""
    if isinstance(value, datetime):
        return value.astimezone(UTC)
    if isinstance(value, str) and len(value) >= 20 and value[10] == "T" and value.endswith("Z"):
        try:
            return datetime.fromisoformat(value).astimezone(UTC)  # io.debezium.time.ZonedTimestamp
        except ValueError:
            return value
    if isinstance(value, Decimal):
        return round(float(value), 6)
    if isinstance(value, float):
        return round(value, 6)
    return value
