"""Build Debezium change events the way they arrive from Kafka: Confluent wire format + Avro.

The Avro schemas are generated from a data contract in the same shape Debezium uses (an
Envelope with before/after/source/op/ts_ms, timestamps as ZonedTimestamp strings), so the code
under test sees real bytes, not hand-made dicts.
"""

from __future__ import annotations

import io
import json
import struct
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import fastavro

from cdc_tools.contracts import Contract
from cdc_tools.events import ChangeEvent

AVRO_TYPES = {
    "long": "long",
    "int": "int",
    "string": "string",
    "boolean": "boolean",
    "double": "double",
}
ZONED = {"type": "string", "connect.name": "io.debezium.time.ZonedTimestamp"}
T0 = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)


def iso(t: datetime) -> str:
    return t.astimezone(UTC).isoformat().replace("+00:00", "Z")


def value_schema(contract: Contract, drop: tuple[str, ...] = (), extra: bool = True) -> dict:
    ns = f"cdc.app.{contract.dataset}"
    fields = []
    for f in contract.fields:
        if f.name in drop:
            continue
        t: Any = ZONED if f.type == "timestamp" else AVRO_TYPES[f.type]
        fields.append(
            {"name": f.name, "type": t}
            if f.required
            else {"name": f.name, "type": ["null", t], "default": None}
        )
    if extra:  # a source column the contract does not promise: must not reach silver
        fields.append({"name": "internal_note", "type": ["null", "string"], "default": None})
    row = {"type": "record", "name": "Value", "namespace": ns, "fields": fields}
    source = {
        "type": "record",
        "name": "Source",
        "namespace": "io.debezium.connector.postgresql",
        "fields": [
            {"name": "ts_ms", "type": "long"},
            {"name": "table", "type": "string"},
            {"name": "txId", "type": ["null", "long"], "default": None},
            {"name": "lsn", "type": ["null", "long"], "default": None},
        ],
    }
    return {
        "type": "record",
        "name": "Envelope",
        "namespace": ns,
        "fields": [
            {"name": "before", "type": ["null", row], "default": None},
            {"name": "after", "type": ["null", f"{ns}.Value"], "default": None},
            {"name": "source", "type": source},
            {"name": "op", "type": "string"},
            {"name": "ts_ms", "type": ["null", "long"], "default": None},
        ],
    }


def key_schema(contract: Contract) -> dict:
    return {
        "type": "record",
        "name": "Key",
        "namespace": f"cdc.app.{contract.dataset}",
        "fields": [
            {"name": k, "type": AVRO_TYPES[contract.field(k).type]} for k in contract.primary_key
        ],
    }


def wire(schema_id: int, schema: dict, record: dict) -> bytes:
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, fastavro.parse_schema(schema), record)
    return b"\x00" + struct.pack(">I", schema_id) + buf.getvalue()


class StubRegistry:
    """Stands in for SchemaCache: id -> schema JSON."""

    def __init__(self, schemas: dict[int, dict]) -> None:
        self.schemas = {i: json.dumps(s) for i, s in schemas.items()}

    def resolve(self, ids: set[int]) -> dict[int, str]:
        return {i: self.schemas[i] for i in ids if i in self.schemas}


@dataclass
class Topic:
    """Produces messages for one table, like Debezium would: per-key partition, growing offsets."""

    contract: Contract
    value_id: int = 2
    key_id: int = 1
    partitions: int = 3
    next_offset: dict[int, int] = field(default_factory=dict)
    lsn: int = 1000
    messages: list[dict] = field(default_factory=list)
    events: list[ChangeEvent] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.vschema = value_schema(self.contract)
        self.kschema = key_schema(self.contract)

    @property
    def topic(self) -> str:
        return self.contract.topic

    def _partition(self, key: dict) -> int:
        return hash(tuple(key.values())) % self.partitions

    def _send(
        self,
        key: dict,
        value: dict | None,
        *,
        value_bytes: bytes | None = None,
        lsn: int | None = None,
    ) -> dict:
        p = self._partition(key)
        off = self.next_offset.get(p, 0)
        self.next_offset[p] = off + 1
        msg = {
            "key": wire(self.key_id, self.kschema, key),
            "value": value_bytes
            if value_bytes is not None
            else (None if value is None else wire(self.value_id, self.vschema, value)),
            "topic": self.topic,
            "partition": p,
            "offset": off,
            "timestamp": T0 + timedelta(seconds=len(self.messages)),
        }
        self.messages.append(msg)
        self.events.append(ChangeEvent(self.topic, p, off, key, value))
        return msg

    def change(
        self, op: str, before: dict | None, after: dict | None, lsn: int | None = None
    ) -> dict:
        if lsn is None:
            self.lsn += 8
            lsn = self.lsn
        row = after if after is not None else before
        assert row is not None
        key = {k: row[k] for k in self.contract.primary_key}
        value = {
            "before": before,
            "after": after,
            "source": {
                "ts_ms": int(T0.timestamp() * 1000) + lsn,
                "table": self.contract.dataset,
                "txId": lsn // 8,
                "lsn": lsn,
            },
            "op": op,
            "ts_ms": int(T0.timestamp() * 1000) + lsn + 50,
        }
        return self._send(key, value, lsn=lsn)

    def tombstone(self, row: dict) -> dict:
        return self._send({k: row[k] for k in self.contract.primary_key}, None)

    def raw(self, key_row: dict, value_bytes: bytes) -> dict:
        """A message whose value bytes are whatever we say (corrupt, wrong schema...)."""
        msg = self._send(
            {k: key_row[k] for k in self.contract.primary_key}, None, value_bytes=value_bytes
        )
        self.events.pop()  # not a valid change event
        return msg


def order(order_id: int, status: str = "placed", **kw: Any) -> dict:
    placed = T0 + timedelta(minutes=order_id)
    row = {
        "order_id": order_id,
        "customer_id": 100 + order_id,
        "restaurant_id": 1 + order_id % 3,
        "courier_id": None,
        "status": status,
        "subtotal_cents": 2500,
        "delivery_fee_cents": 249,
        "tip_cents": 100,
        "promo_code": None,
        "delivery_lat": 52.37,
        "delivery_lon": 4.89,
        "placed_at": iso(placed),
        "accepted_at": None,
        "picked_up_at": None,
        "delivered_at": None,
        "cancelled_at": None,
        "cancel_reason": None,
        "updated_at": iso(placed),
        "internal_note": None,
    }
    row.update(kw)
    return row


def kafka_df(spark, messages: list[dict]):
    return spark.createDataFrame(
        messages,
        "key BINARY, value BINARY, topic STRING, partition INT, offset BIGINT, timestamp TIMESTAMP",
    )
