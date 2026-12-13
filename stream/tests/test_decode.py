"""Decoding: Confluent wire format, one writer schema per id, errors become data."""

import json

from cdcfactory import StubRegistry, Topic, kafka_df, order, value_schema, wire

from lakehouse.decode import NOT_WIRE_FORMAT, decode_cdc


def _decode(spark, topic: Topic, registry: dict[int, dict]):
    """Decode the topic's messages; id 10 is the key schema, every other id a value schema."""
    stub = StubRegistry(registry)
    keys = {i: s for i, s in stub.schemas.items() if i == 10}
    values = {i: s for i, s in stub.schemas.items() if i != 10}
    df = kafka_df(spark, topic.messages)
    return {
        (r["kafka_partition"], r["kafka_offset"]): r for r in decode_cdc(df, values, keys).collect()
    }


def test_each_message_is_decoded_with_its_own_writer_schema(spark, contracts):
    c = contracts["orders"]
    v1 = value_schema(c, drop=("promo_code",))  # before migration 002
    t = Topic(c, value_id=11, key_id=10)
    t.vschema = v1
    old = t.change("c", None, {k: v for k, v in order(1).items() if k != "promo_code"})
    t.value_id, t.vschema = 12, value_schema(c)  # the producer moved to schema v2
    new = t.change("c", None, order(2, promo_code="LUNCH5"))

    rows = _decode(spark, t, {10: t.kschema, 11: v1, 12: t.vschema})
    a, b = rows[(old["partition"], old["offset"])], rows[(new["partition"], new["offset"])]
    assert (a["value_schema_id"], b["value_schema_id"]) == (11, 12)
    assert a["decode_error"] is None and b["decode_error"] is None
    assert "promo_code" not in json.loads(a["after_json"])
    assert json.loads(b["after_json"])["promo_code"] == "LUNCH5"
    assert json.loads(a["key_json"]) == {"order_id": 1}
    assert a["op"] == "c" and a["lsn"] > 0


def test_one_fixed_schema_cannot_read_older_messages(spark, contracts):
    """Why we decode per schema id: Avro binary has no field names, only the writer's layout."""
    c = contracts["orders"]
    v1 = value_schema(c, drop=("promo_code",))
    t = Topic(c, value_id=11, key_id=10)
    t.vschema = v1
    msg = t.change("c", None, {k: v for k, v in order(3).items() if k != "promo_code"})

    # Pretend id 11 is the v2 schema: the reader expects a promo_code that isn't in the bytes.
    rows = _decode(spark, t, {10: t.kschema, 11: value_schema(c)})
    r = rows[(msg["partition"], msg["offset"])]
    good = order(3)
    after = json.loads(r["after_json"]) if r["after_json"] else None
    assert r["decode_error"] is not None or after is None or after != {**good, "promo_code": None}


def test_bad_messages_get_a_reason_instead_of_failing_the_batch(spark, contracts):
    c = contracts["orders"]
    t = Topic(c, value_id=12, key_id=10)
    ok = t.change("c", None, order(5))
    tomb = t.tombstone(order(5))
    no_magic = t.raw(order(6), b"\x01garbage")
    unknown_id = t.raw(
        order(7),
        wire(
            99,
            t.vschema,
            {
                "before": None,
                "after": order(7),
                "source": {"ts_ms": 1, "table": "orders", "txId": 1, "lsn": 1},
                "op": "c",
                "ts_ms": 1,
            },
        ),
    )
    corrupt = t.raw(order(8), b"\x00\x00\x00\x00\x0c" + b"\xff" * 3)

    rows = _decode(spark, t, {10: t.kschema, 12: t.vschema})

    def get(m):
        return rows[(m["partition"], m["offset"])]

    assert get(ok)["decode_error"] is None
    assert get(tomb)["is_tombstone"] and get(tomb)["decode_error"] is None
    assert get(no_magic)["value_schema_id"] == NOT_WIRE_FORMAT
    assert "wire format" in get(no_magic)["decode_error"]
    assert "schema id 99" in get(unknown_id)["decode_error"]
    assert "schema id 12" in get(corrupt)["decode_error"]
