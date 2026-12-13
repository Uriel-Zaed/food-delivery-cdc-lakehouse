"""End-to-end: Postgres -> Debezium -> Redpanda -> Schema Registry, on the running stack.

Needs `make cdc-up`. Writes to the `delivery` database through the simulator, like the app would.
"""

import json
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from confluent_kafka import TopicPartition

from cdc_tools.contracts import Registry, check_registry, load_contracts, schema_variants
from cdc_tools.events import EventReader
from cdc_tools.settings import CdcSettings
from cdc_tools.verify import verify_table, wait_caught_up
from simulator.clock import SimClock
from simulator.config import DatabaseSettings, SimConfig
from simulator.engine import Simulation
from simulator.postgres import PostgresRepository, connect

pytestmark = pytest.mark.e2e

CONTRACTS = load_contracts(Path(__file__).resolve().parents[2] / "contracts")
SETTINGS = CdcSettings()


@pytest.fixture(scope="module")
def conn():
    try:
        httpx.get(f"{SETTINGS.connect_url}/connectors", timeout=3).raise_for_status()
    except httpx.HTTPError:
        pytest.fail("CDC stack not reachable: run `make cdc-up` first")
    with connect(DatabaseSettings().database_url) as c:
        yield c


@pytest.fixture(scope="module")
def reader():
    return EventReader(SETTINGS)


@pytest.fixture(scope="module")
def simulated(conn):
    """15 simulated minutes of app traffic, then wait until Debezium has published all of it."""
    repo = PostgresRepository(conn)
    start = max(datetime.now(UTC), repo.latest_event_time() or datetime.now(UTC))
    summary = Simulation(
        SimConfig(speed=0, duration_minutes=15, seed=int(time.time())),
        repo,
        SimClock(start, speed=0),
    ).run()
    assert summary.errors == 0
    wait_caught_up(conn)
    return summary


def test_every_table_replays_to_the_same_state(simulated, conn, reader):
    reports = [verify_table(reader, conn, c) for c in CONTRACTS]
    bad = {
        r.table: (len(r.missing_in_topic), len(r.extra_in_topic), r.different[:3])
        for r in reports
        if not r.ok
    }
    assert not bad, bad
    assert sum(r.events["u"] for r in reports) > 0


def test_delete_emits_before_image_and_tombstone(simulated, conn, reader):
    topic = "cdc.app.customers"
    consumer = reader.consumer(from_beginning=True)
    parts = consumer.list_topics(topic, timeout=10).topics[topic].partitions
    start = {p: consumer.get_watermark_offsets(TopicPartition(topic, p))[1] for p in parts}

    email = f"e2e.{uuid.uuid4().hex[:10]}@example.com"
    with conn.transaction():
        cid = conn.execute(
            "INSERT INTO app.customers (full_name, email, zone_id) VALUES ('E2E Test', %s, 1) "
            "RETURNING customer_id",
            (email,),
        ).fetchone()[0]
    with conn.transaction():
        conn.execute("UPDATE app.customers SET zone_id = 2 WHERE customer_id = %s", (cid,))
    with conn.transaction():
        conn.execute("DELETE FROM app.customers WHERE customer_id = %s", (cid,))

    consumer.assign([TopicPartition(topic, p, o) for p, o in start.items()])
    seen = []
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and len(seen) < 4:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        e = reader.decode(msg)
        if e.key == {"customer_id": cid}:
            seen.append(e)
    consumer.close()

    assert [e.op for e in seen] == ["c", "u", "d", "tombstone"]
    delete = seen[2].value
    # REPLICA IDENTITY FULL: the delete carries the whole old row, not just the key.
    assert delete["before"]["email"] == email and delete["before"]["zone_id"] == 2
    assert delete["after"] is None
    assert len({e.partition for e in seen}) == 1, "one key, one partition: per-key order"


def test_registered_schemas_match_contracts(simulated):
    reg = Registry(SETTINGS.schema_registry_url)
    problems = [p for c in CONTRACTS for p in check_registry(reg, c)]
    assert problems == []


def test_registry_accepts_additive_and_rejects_breaking_changes(simulated):
    reg = Registry(SETTINGS.schema_registry_url)
    orders = next(c for c in CONTRACTS if c.dataset == "orders")
    latest = json.loads(reg.latest(orders.value_subject)["schema"])
    verdicts = {
        name: reg.is_compatible(orders.value_subject, schema)[0]
        for name, schema in schema_variants(latest, orders).items()
    }
    assert verdicts.pop("add an optional column (nullable, default null)") is True
    assert verdicts and not any(verdicts.values()), verdicts
