"""The contract gate: YAML rules evaluated as Spark SQL, CHECK-constraint semantics."""

import json

from lakehouse.gate import contract_checks, parse_image, violations


def _check(spark, contract, rows: list[dict]) -> list[list[str]]:
    df = spark.createDataFrame([(json.dumps(r),) for r in rows], "j STRING")
    typed = df.select(*parse_image("j", contract))
    return [r["v"] for r in typed.select(violations(contract).alias("v")).collect()]


def _order(**kw):
    row = {
        "order_id": 1, "customer_id": 2, "restaurant_id": 3, "courier_id": 4, "status": "delivered",
        "subtotal_cents": 2000, "delivery_fee_cents": 249, "tip_cents": 200, "promo_code": None,
        "delivery_lat": 52.3, "delivery_lon": 4.9, "placed_at": "2026-12-13T12:00:00Z",
        "accepted_at": "2026-12-13T12:02:00Z", "picked_up_at": "2026-12-13T12:15:00.123456Z",
        "delivered_at": "2026-12-13T12:30:00Z", "cancelled_at": None, "cancel_reason": None,
        "updated_at": "2026-12-13T12:30:00Z",
    }  # fmt: skip
    row.update(kw)
    return row


def test_checks_come_from_the_contract(contracts):
    names = [n for n, _ in contract_checks(contracts["orders"])]
    assert "required:order_id" in names
    assert "allowed:status" in names and "allowed:cancel_reason" in names
    assert "rule:tip_is_reasonable" in names and "rule:lifecycle_in_order" in names


def test_valid_order_passes(spark, contracts):
    assert _check(spark, contracts["orders"], [_order()]) == [[]]


def test_violations_are_named(spark, contracts):
    c = contracts["orders"]
    got = _check(
        spark,
        c,
        [
            _order(tip_cents=2000 * 50),  # SIM_POISON_PCT writes exactly this
            _order(status="teleported"),
            _order(courier_id=None),
            _order(delivered_at="2026-12-13T12:10:00Z"),  # before pickup
            _order(restaurant_id=None),
        ],
    )
    assert got == [
        ["rule:tip_is_reasonable"],
        ["allowed:status"],
        ["rule:delivered_has_courier"],
        ["rule:lifecycle_in_order"],
        ["required:restaurant_id"],
    ]


def test_null_means_unknown_not_invalid(spark, contracts):
    """Like a SQL CHECK constraint: an optional NULL field doesn't violate allowed/rules."""
    c = contracts["orders"]
    row = _order(
        status="placed", courier_id=None, accepted_at=None, picked_up_at=None, delivered_at=None
    )
    assert _check(spark, c, [row]) == [[]]


def test_timestamps_are_parsed_from_debezium_strings(spark, contracts):
    c = contracts["orders"]
    df = spark.createDataFrame([(json.dumps(_order()),)], "j STRING").select(*parse_image("j", c))
    r = df.first()
    assert dict(df.dtypes)["picked_up_at"] == "timestamp"
    assert r["picked_up_at"].microsecond == 123456
