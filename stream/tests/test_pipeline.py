"""One CDC micro-batch end to end on a local Iceberg catalog: decode, bronze, gate,
quarantine + DLQ, silver MERGE. Then the same batch again (a Spark retry), then stale resends."""

from __future__ import annotations

import pytest
from cdcfactory import StubRegistry, Topic, kafka_df, order

from cdc_tools.events import fold, normalize
from lakehouse import tables
from lakehouse.commitlog import IdempotentWriter
from lakehouse.pipeline import CdcContext, process_cdc_batch

DATASETS = ("orders", "customers")


@pytest.fixture
def lake(spark, contracts):
    for d in DATASETS:
        spark.sql(f"DROP TABLE IF EXISTS {tables.bronze(d)}")
        spark.sql(f"DROP TABLE IF EXISTS {tables.silver(d)}")
    for t in (tables.QUARANTINE, tables.DELETES):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    tables.ensure_tables(spark, [contracts[d] for d in DATASETS])
    return spark


class Harness:
    def __init__(self, spark, contracts, writer_id="query-1"):
        self.spark = spark
        self.orders = Topic(contracts["orders"], value_id=2, key_id=1)
        self.customers = Topic(contracts["customers"], value_id=4, key_id=3)
        reg = {
            1: self.orders.kschema,
            2: self.orders.vschema,
            3: self.customers.kschema,
            4: self.customers.vschema,
        }
        self.dlq: list = []
        self.ctx = CdcContext(
            contracts={d: contracts[d] for d in DATASETS},
            schemas=StubRegistry(reg),  # type: ignore[arg-type]
            writer=IdempotentWriter(spark, writer_id),
            bootstrap_servers="unused",
            dlq=lambda df: self.dlq.extend(df.collect()),
        )

    def run(self, messages, batch_id):
        return process_cdc_batch(kafka_df(self.spark, messages), batch_id, self.ctx)


def silver_state(spark, contract):
    names = [f.name for f in contract.fields]
    return {
        tuple(r[k] for k in contract.primary_key): {n: normalize(r[n]) for n in names}
        for r in spark.table(tables.silver(contract.dataset)).collect()
    }


def folded(events, contract):
    names = [f.name for f in contract.fields]
    return {
        k: {n: normalize(v.get(n)) for n in names}
        for k, v in fold(events, contract.primary_key).items()
    }


def first_batch(h: Harness):
    """Inserts, updates, a contract violation, a delete + tombstone, a corrupt message."""
    o, c = h.orders, h.customers
    t1, t2, t3 = (order(i)["placed_at"] for i in (1, 2, 3))
    o.change("c", None, order(1))
    o.change("u", order(1), order(1, "accepted", accepted_at=t1))
    o.change("c", None, order(2))
    o.change(
        "u", order(2), order(2, "cancelled", cancelled_at=t2, cancel_reason="customer_cancelled")
    )
    o.change("c", None, order(3))
    picked = order(3, "picked_up", courier_id=7, accepted_at=t3, picked_up_at=t3)
    o.change("u", order(3), picked)
    delivered = dict(picked, status="delivered", delivered_at=t3, tip_cents=2500 * 50)  # poison
    poison = o.change("u", picked, delivered)
    o.change("c", None, order(4))
    o.change("d", order(4), None)
    o.tombstone(order(4))
    corrupt = o.raw(order(5), b"\x00\x00\x00\x00\x02" + b"\xff\xfe")
    cust = {
        "customer_id": 9, "full_name": "Ann Example", "email": "ann@example.com", "phone": None,
        "zone_id": 1, "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
        "internal_note": None,
    }  # fmt: skip
    c.change("r", None, cust)
    c.change("d", cust, None)
    c.tombstone(cust)
    # The gate keeps the poison update out of silver, so the expected state skips it too.
    o.events = [
        e for e in o.events if (e.partition, e.offset) != (poison["partition"], poison["offset"])
    ]
    return o.messages + c.messages, poison, corrupt


def test_batch_lands_everywhere_exactly_once(lake, contracts):
    spark = lake
    h = Harness(spark, contracts)
    messages, poison, corrupt = first_batch(h)

    stats = h.run(messages, batch_id=0)
    assert stats["quarantined"] == {
        "orders:cannot decode value with schema id 2": 1,
        "orders:rule:tip_is_reasonable": 1,
    }

    # bronze: every decodable message (poison and tombstones included), nothing else
    bronze = spark.table(tables.bronze("orders")).collect()
    assert len(bronze) == len(h.orders.messages) - 1
    assert sum(r["is_tombstone"] for r in bronze) == 1
    # quarantine + DLQ: the undecodable message and the contract violation
    q = {
        (r["stage"], r["kafka_offset"], r["kafka_partition"])
        for r in spark.table(tables.QUARANTINE).collect()
    }
    assert q == {
        ("decode", corrupt["offset"], corrupt["partition"]),
        ("contract", poison["offset"], poison["partition"]),
    }
    assert len(h.dlq) == 2 and {r["table_name"] for r in h.dlq} == {"orders"}
    # silver == replaying the valid events (the same fold() that verifies CDC in Phase 2)
    for d, topic in (("orders", h.orders), ("customers", h.customers)):
        assert silver_state(spark, contracts[d]) == folded(topic.events, contracts[d]), d
    assert (
        silver_state(spark, contracts["orders"])[(3,)]["status"] == "picked_up"
    )  # last valid state
    assert "internal_note" not in spark.table(tables.silver("orders")).columns
    assert {r["table_name"] for r in spark.table(tables.DELETES).collect()} == {
        "orders",
        "customers",
    }

    # The same batch again, as Spark does after a crash before its checkpoint commit.
    before = {
        t: spark.table(t).count()
        for t in (tables.bronze("orders"), tables.QUARANTINE, tables.DELETES)
    }
    silver_before = silver_state(spark, contracts["orders"])
    restarted = Harness(spark, contracts)  # new process: markers are read back from snapshots
    restarted.orders, restarted.customers = h.orders, h.customers
    restarted.run(messages, batch_id=0)
    assert {t: spark.table(t).count() for t in before} == before
    assert restarted.dlq == []  # quarantine already had batch 0, so the DLQ was not re-sent
    assert silver_state(spark, contracts["orders"]) == silver_before


def test_stale_resends_change_nothing(lake, contracts):
    """Debezium is at-least-once: after a Connect crash it re-sends older events. They must
    neither move a row backwards nor bring a deleted row back."""
    spark = lake
    h = Harness(spark, contracts)
    messages, *_ = first_batch(h)
    h.run(messages, batch_id=0)
    expected = silver_state(spark, contracts["orders"])

    o = h.orders
    first_lsn = {
        e.value["after"]["order_id"]: e.value["source"]["lsn"]
        for e in o.events
        if e.value and e.value["op"] == "c"
    }
    resend = [
        o.change("c", None, order(1), lsn=first_lsn[1]),  # order 1 is 'accepted' in silver
        o.change("c", None, order(4), lsn=first_lsn[4]),  # order 4 was deleted
    ]
    h.run(resend, batch_id=1)
    assert silver_state(spark, contracts["orders"]) == expected


def test_new_writer_id_is_not_skipped(lake, contracts):
    """A new checkpoint (new query id) starts at batch 0 again: its appends must not be
    mistaken for ones already done by the old query."""
    spark = lake
    h = Harness(spark, contracts, writer_id="old-query")
    h.run([h.orders.change("c", None, order(1))], batch_id=5)
    h2 = Harness(spark, contracts, writer_id="new-query")
    h2.orders.next_offset = dict(h.orders.next_offset)
    h2.run([h2.orders.change("c", None, order(2))], batch_id=0)
    assert spark.table(tables.bronze("orders")).count() == 2
