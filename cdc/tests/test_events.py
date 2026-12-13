"""Unit tests for replaying change events (the logic silver will use in Phase 3)."""

from datetime import UTC, datetime
from decimal import Decimal

from cdc_tools.events import ChangeEvent, fold, normalize
from cdc_tools.tail import describe

SOURCE = {"lsn": 1, "txId": 7, "ts_ms": 1_000}


def ev(op, before=None, after=None, offset=0, key=None):
    row = after or before
    value = (
        None
        if op == "tombstone"
        else {
            "op": op,
            "before": before,
            "after": after,
            "source": SOURCE,
            "ts_ms": 1_250,
        }
    )
    return ChangeEvent("cdc.app.orders", 0, offset, key or {"order_id": row["order_id"]}, value)


def test_fold_applies_inserts_updates_and_deletes_in_order():
    events = [
        ev("r", after={"order_id": 1, "status": "placed"}),
        ev("c", after={"order_id": 2, "status": "placed"}),
        ev(
            "u",
            before={"order_id": 1, "status": "placed"},
            after={"order_id": 1, "status": "accepted"},
        ),
        ev("d", before={"order_id": 2, "status": "placed"}),
        ev("tombstone", before={"order_id": 2}),
    ]
    assert fold(events, ["order_id"]) == {(1,): {"order_id": 1, "status": "accepted"}}


def test_fold_is_idempotent_for_redelivered_events():
    """At-least-once delivery can repeat events; replaying the latest state must not change."""
    events = [
        ev("c", after={"order_id": 1, "status": "placed"}),
        ev(
            "u",
            before={"order_id": 1, "status": "placed"},
            after={"order_id": 1, "status": "accepted"},
        ),
    ]
    assert fold(events + events[1:], ["order_id"]) == fold(events, ["order_id"])


def test_normalize_makes_postgres_and_debezium_values_comparable():
    pg = datetime(2026, 12, 13, 15, 6, 47, 123456, tzinfo=UTC)
    assert normalize(pg) == normalize("2026-12-13T15:06:47.123456Z")
    assert normalize(Decimal("4.2")) == normalize(4.2)
    assert normalize("not a timestamp") == "not a timestamp"


def test_describe_shows_only_changed_fields():
    line = describe(
        ev(
            "u",
            before={"order_id": 1, "status": "placed", "tip_cents": 0, "updated_at": "a"},
            after={"order_id": 1, "status": "accepted", "tip_cents": 0, "updated_at": "b"},
        )
    )
    assert "status: placed -> accepted" in line
    assert "tip_cents" not in line and "updated_at" not in line
    assert "capture_lag=250ms" in line
    assert "TOMBSTONE" in describe(ev("tombstone", before={"order_id": 1}))
