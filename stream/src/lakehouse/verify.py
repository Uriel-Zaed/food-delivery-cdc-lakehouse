"""Prove the lake is right, from plain Python (PyIceberg reads the tables; no Spark needed).

1. **Offsets: no duplicates, no gaps.** Every Kafka message must land exactly once in the lake:
   in ``bronze.<table>`` (decoded) or in ``bronze.quarantine`` with stage ``decode`` (could not
   be decoded). For each partition the lake must hold every offset from the low to the high
   watermark, each once. Run after a ``kill -9`` of Spark to show exactly-once end to end.
2. **Silver vs Postgres.** Every contracted field of every row, deletes included, after the
   stream has caught up. Rows whose latest change was quarantined by the contract gate are
   expected to differ (silver keeps the last *valid* state); they are reported separately.

Like ``make cdc-verify``, run it with the simulator stopped.
"""

from __future__ import annotations

import json
import time
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from cdc_tools.contracts import Contract
from cdc_tools.events import normalize


# --------------------------------------------------------------------------- offsets
@dataclass
class PartitionCheck:
    partition: int
    low: int
    high: int
    rows: int = 0
    duplicates: int = 0
    missing: list[tuple[int, int]] = field(default_factory=list)  # [first, last] ranges

    @property
    def ok(self) -> bool:
        return not self.duplicates and not self.missing


def missing_ranges(present: Iterable[int], low: int, high: int) -> list[tuple[int, int]]:
    """Offsets in [low, high) that are not in ``present``, as inclusive ranges."""
    have = sorted({o for o in present if low <= o < high})
    out, expect = [], low
    for o in have:
        if o > expect:
            out.append((expect, o - 1))
        expect = o + 1
    if expect < high:
        out.append((expect, high - 1))
    return out


def check_offsets(
    offsets: Mapping[int, list[int]], watermarks: Mapping[int, tuple[int, int]]
) -> list[PartitionCheck]:
    """``offsets``: partition -> every offset found in the lake. ``watermarks``: Kafka's
    partition -> (low, high), high = next offset to be written."""
    checks = []
    for p, (low, high) in sorted(watermarks.items()):
        found = offsets.get(p, [])
        counts = Counter(found)
        checks.append(
            PartitionCheck(
                partition=p,
                low=low,
                high=high,
                rows=len(found),
                duplicates=sum(n - 1 for n in counts.values() if n > 1),
                missing=missing_ranges(counts, low, high),
            )
        )
    return checks


# --------------------------------------------------------------------------- silver
@dataclass
class SilverReport:
    table: str
    db_rows: int = 0
    silver_rows: int = 0
    missing: list[tuple] = field(default_factory=list)
    extra: list[tuple] = field(default_factory=list)
    different: list[tuple[tuple, str, Any, Any]] = field(default_factory=list)
    quarantined: set[tuple] = field(default_factory=set)  # differing keys explained by the gate

    @property
    def ok(self) -> bool:
        return not (self.missing or self.extra or self.different)


def _norm(value: Any) -> Any:
    if isinstance(value, datetime) and value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return normalize(value)


def compare_rows(
    contract: Contract,
    db: Mapping[tuple, Mapping[str, Any]],
    silver: Mapping[tuple, Mapping[str, Any]],
    quarantined_keys: set[tuple] = frozenset(),  # type: ignore[assignment]
) -> SilverReport:
    """Field-by-field comparison of two {primary key: row} maps (the same idea as cdc verify)."""
    r = SilverReport(contract.dataset, db_rows=len(db), silver_rows=len(silver))
    names = [f.name for f in contract.fields]
    explained: set[tuple] = set()
    for key in sorted(set(db) - set(silver)):
        if key in quarantined_keys:
            explained.add(key)
        else:
            r.missing.append(key)
    for key in sorted(set(silver) - set(db)):
        if key in quarantined_keys:
            explained.add(key)
        else:
            r.extra.append(key)
    for key in sorted(set(db) & set(silver)):
        diffs = [
            (key, n, _norm(db[key].get(n)), _norm(silver[key].get(n)))
            for n in names
            if _norm(db[key].get(n)) != _norm(silver[key].get(n))
        ]
        if not diffs:
            continue
        if key in quarantined_keys:
            explained.add(key)
        else:
            r.different += diffs
    r.quarantined = explained
    return r


# --------------------------------------------------------------------------- I/O
class Lake:
    """Reads lake tables with PyIceberg."""

    def __init__(self, properties: dict[str, str]) -> None:
        from pyiceberg.catalog import load_catalog

        self.catalog = load_catalog("lake", **properties)

    def rows(self, table: str, fields: tuple[str, ...] = ("*",), row_filter: str | None = None):
        t = self.catalog.load_table(table)
        scan = (
            t.scan(selected_fields=fields, row_filter=row_filter)
            if row_filter
            else t.scan(selected_fields=fields)
        )
        return scan.to_arrow().to_pylist()

    def snapshot_id(self, table: str) -> int | None:
        snap = self.catalog.load_table(table).current_snapshot()
        return snap.snapshot_id if snap else None

    def lake_offsets(self, contract: Contract) -> dict[int, list[int]]:
        out: dict[int, list[int]] = {}
        for r in self.rows(f"bronze.{contract.dataset}", ("kafka_partition", "kafka_offset")):
            out.setdefault(r["kafka_partition"], []).append(r["kafka_offset"])
        for r in self.rows(
            "bronze.quarantine",
            ("kafka_partition", "kafka_offset"),
            f"stage == 'decode' and kafka_topic == '{contract.topic}'",
        ):
            out.setdefault(r["kafka_partition"], []).append(r["kafka_offset"])
        return out

    def quarantined_keys(self, contract: Contract) -> set[tuple]:
        keys = set()
        for r in self.rows(
            "bronze.quarantine",
            ("key_json",),
            f"stage == 'contract' and kafka_topic == '{contract.topic}'",
        ):
            k = json.loads(r["key_json"] or "{}")
            keys.add(tuple(k.get(c) for c in contract.primary_key))
        return keys

    def silver_state(self, contract: Contract) -> dict[tuple, dict[str, Any]]:
        names = tuple(f.name for f in contract.fields)
        return {
            tuple(r[k] for k in contract.primary_key): r
            for r in self.rows(f"silver.{contract.dataset}", names)
        }

    def quarantine_summary(self) -> Counter[tuple[str, str, str]]:
        c: Counter[tuple[str, str, str]] = Counter()
        for r in self.rows("bronze.quarantine", ("table_name", "stage", "reasons")):
            for reason in r["reasons"] or []:
                c[(r["table_name"], r["stage"], reason)] += 1
        return c


def kafka_watermarks(bootstrap: str, topic: str) -> dict[int, tuple[int, int]]:
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer(
        {"bootstrap.servers": bootstrap, "group.id": "lake-verify", "enable.auto.commit": False}
    )
    try:
        meta = c.list_topics(topic, timeout=10).topics[topic]
        if meta.error is not None:
            return {}
        return {
            p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            for p in meta.partitions
        }
    finally:
        c.close()


def wait_until_ingested(
    lake: Lake, contracts: list[Contract], bootstrap: str, timeout_s: float = 600
) -> dict[str, dict[int, tuple[int, int]]]:
    """Wait until every Kafka offset is in the lake (or until the timeout), return watermarks."""
    marks = {c.topic: kafka_watermarks(bootstrap, c.topic) for c in contracts}
    deadline = time.monotonic() + timeout_s
    while True:
        behind = []
        for c in contracts:
            got = lake.lake_offsets(c)
            for p, (_low, high) in marks[c.topic].items():
                if high and max(got.get(p, [-1])) < high - 1:
                    behind.append(f"{c.topic}[{p}]")
        if not behind or time.monotonic() > deadline:
            return marks
        time.sleep(5)


def wait_until_quiet(lake: Lake, tables: list[str], quiet_s: float, timeout_s: float = 600) -> None:
    """Wait until no table in ``tables`` got a new snapshot for ``quiet_s`` seconds."""
    deadline = time.monotonic() + timeout_s
    last = {t: lake.snapshot_id(t) for t in tables}
    while time.monotonic() < deadline:
        time.sleep(quiet_s)
        now = {t: lake.snapshot_id(t) for t in tables}
        if now == last:
            return
        last = now
