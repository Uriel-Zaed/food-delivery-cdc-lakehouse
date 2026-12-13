"""The reconciliation logic of `lake verify` (pure Python)."""

from datetime import UTC, datetime

from lakehouse.verify import check_offsets, compare_rows, missing_ranges


def test_missing_ranges():
    assert missing_ranges([0, 1, 2, 5, 6, 9], 0, 10) == [(3, 4), (7, 8)]
    assert missing_ranges([], 3, 5) == [(3, 4)]
    assert missing_ranges([0, 1, 2], 0, 3) == []


def test_offsets_exactly_once():
    checks = check_offsets({0: [0, 1, 2, 3], 1: [0, 1, 1, 3]}, {0: (0, 4), 1: (0, 4), 2: (0, 0)})
    p0, p1, p2 = checks
    assert p0.ok and p2.ok
    assert (p1.duplicates, p1.missing) == (1, [(2, 2)])


def test_offsets_below_retention_are_fine():
    """Bronze keeps history that Kafka retention already deleted: only [low, high) must be there."""
    (p,) = check_offsets({0: [0, 1, 2, 3, 4]}, {0: (3, 5)})
    assert p.ok


def test_compare_rows(contracts):
    c = contracts["zones"]
    db = {(1,): {"zone_id": 1, "name": "A", "city": "X", "center_lat": 1.0, "center_lon": 2.0}}
    assert compare_rows(c, db, {(1,): dict(db[(1,)], center_lat=1.0000000001)}).ok
    r = compare_rows(c, db, {(1,): dict(db[(1,)], name="B"), (2,): db[(1,)]})
    assert (r.different[0][1], r.extra) == ("name", [(2,)])


def test_quarantined_keys_explain_differences(contracts):
    c = contracts["orders"]
    pg = {(1,): {"order_id": 1, "status": "delivered", "tip_cents": 100000}}
    silver = {(1,): {"order_id": 1, "status": "picked_up", "tip_cents": 100}}
    r = compare_rows(c, pg, silver, {(1,)})
    assert r.ok and r.quarantined == {(1,)}


def test_naive_and_aware_timestamps_compare_in_utc(contracts):
    c = contracts["courier_locations"]
    aware = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)
    naive = datetime(2026, 12, 13, 12, 0)
    assert compare_rows(c, {(1,): {"recorded_at": aware}}, {(1,): {"recorded_at": naive}}).ok
