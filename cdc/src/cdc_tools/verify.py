"""End-to-end proof that CDC lost nothing: replay each topic and compare it with Postgres.

1. Note Postgres's current WAL position (LSN).
2. Wait until the replication slot has *confirmed* that LSN. Debezium only confirms after the
   events are safely in Kafka, so every change up to that point is now in the topics.
3. Replay each topic from offset 0 (``fold``: apply c/r/u, remove on d).
4. Compare the result with the table, field by field, for every contracted field.

Run it with the simulator stopped, or changes made after step 1 show up as differences.
"""

from __future__ import annotations

import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Any

import psycopg
from psycopg import sql

from cdc_tools.contracts import Contract
from cdc_tools.events import EventReader, fold, normalize


def wait_caught_up(
    conn: psycopg.Connection, slot: str = "dbz_app", timeout_s: float = 180
) -> float:
    """Seconds it took the slot to confirm the WAL position at call time."""
    target = conn.execute("SELECT pg_current_wal_lsn()").fetchone()[0]  # type: ignore[index]
    start = time.monotonic()
    while time.monotonic() - start < timeout_s:
        row = conn.execute(
            "SELECT confirmed_flush_lsn >= %s::pg_lsn FROM pg_replication_slots WHERE slot_name = %s",
            (target, slot),
        ).fetchone()
        if row is None:
            raise RuntimeError(
                f"replication slot {slot} does not exist: is the connector registered?"
            )
        if row[0]:
            return time.monotonic() - start
        time.sleep(1)
    raise TimeoutError(f"slot {slot} did not confirm {target} within {timeout_s}s")


@dataclass
class TableReport:
    table: str
    events: Counter[str] = field(default_factory=Counter)
    db_rows: int = 0
    topic_rows: int = 0
    missing_in_topic: list[tuple] = field(default_factory=list)
    extra_in_topic: list[tuple] = field(default_factory=list)
    different: list[tuple[tuple, str, Any, Any]] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not (self.missing_in_topic or self.extra_in_topic or self.different)


def verify_table(reader: EventReader, conn: psycopg.Connection, contract: Contract) -> TableReport:
    report = TableReport(contract.table)
    names = [f.name for f in contract.fields]

    events = list(reader.read_all(contract.topic))
    report.events = Counter(e.op for e in events)
    state = fold(events, contract.primary_key)
    report.topic_rows = len(state)

    schema, table = contract.table.split(".", 1)
    query = sql.SQL("SELECT {} FROM {}.{}").format(
        sql.SQL(", ").join(map(sql.Identifier, names)),
        sql.Identifier(schema),
        sql.Identifier(table),
    )
    db = {}
    for row in conn.execute(query):
        record = dict(zip(names, row, strict=True))
        db[tuple(record[k] for k in contract.primary_key)] = record
    report.db_rows = len(db)

    report.missing_in_topic = sorted(set(db) - set(state))
    report.extra_in_topic = sorted(set(state) - set(db))
    for key in set(db) & set(state):
        for name in names:
            a, b = normalize(db[key].get(name)), normalize(state[key].get(name))
            if a != b:
                report.different.append((key, name, a, b))
    return report
