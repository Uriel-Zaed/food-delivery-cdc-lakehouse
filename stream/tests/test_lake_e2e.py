"""End-to-end: app -> Postgres -> Debezium -> Kafka -> Spark -> Iceberg, on the running stack.

Needs `make stream-up`. Writes app traffic (with poison tips) and deletes one order, waits until
the stream has caught up, then checks the lake like `make stream-verify` does.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from pathlib import Path

import pytest

from cdc_tools.contracts import load_contracts
from cdc_tools.settings import CdcSettings
from cdc_tools.verify import wait_caught_up
from lakehouse.settings import LakeSettings
from lakehouse.verify import (
    Lake,
    check_offsets,
    compare_rows,
    wait_until_ingested,
    wait_until_quiet,
)
from simulator.clock import SimClock
from simulator.config import DatabaseSettings, SimConfig
from simulator.engine import Simulation
from simulator.postgres import PostgresRepository, connect

pytestmark = [pytest.mark.e2e, pytest.mark.lake]

CONTRACTS = load_contracts(Path(__file__).resolve().parents[2] / "contracts")
SETTINGS = LakeSettings()


@pytest.fixture(scope="module")
def lake():
    # Spark reports healthy as soon as its UI is up, but creates the tables in its first
    # micro-batch, seconds to a minute later (slower on a CI runner). Wait for them.
    deadline = time.monotonic() + 300
    while True:
        try:
            lake = Lake(SETTINGS.pyiceberg_properties)
            lake.catalog.load_table("silver.orders")
            return lake
        except Exception as e:
            if time.monotonic() > deadline:
                pytest.fail(
                    f"lake not reachable or not initialised ({e}): run `make stream-up` first"
                )
            time.sleep(5)


@pytest.fixture(scope="module")
def conn():
    with connect(DatabaseSettings().database_url) as c:
        yield c


@pytest.fixture(scope="module")
def traffic(conn, lake):
    """40 simulated minutes (orders get delivered) with 30% poison tips, plus one hard delete."""
    repo = PostgresRepository(conn)
    start = max(datetime.now(UTC), repo.latest_event_time() or datetime.now(UTC))
    summary = Simulation(
        SimConfig(speed=0, duration_minutes=40, seed=int(time.time()), poison_pct=0.3),
        repo,
        SimClock(start, speed=0),
    ).run()
    assert summary.errors == 0
    deleted = conn.execute(
        "DELETE FROM app.orders WHERE order_id = (SELECT max(order_id) FROM app.orders "
        "WHERE status IN ('delivered', 'cancelled')) RETURNING order_id"
    ).fetchone()[0]
    wait_caught_up(conn)
    marks = wait_until_ingested(lake, CONTRACTS, CdcSettings().bootstrap_servers, timeout_s=600)
    wait_until_quiet(
        lake, [f"silver.{c.dataset}" for c in CONTRACTS], SETTINGS.trigger_seconds + 15
    )
    return {"deleted": deleted, "marks": marks}


def test_every_kafka_offset_is_in_the_lake_exactly_once(lake, traffic):
    bad = {}
    for c in CONTRACTS:
        for ch in check_offsets(lake.lake_offsets(c), traffic["marks"][c.topic]):
            if not ch.ok:
                bad[f"{c.topic}[{ch.partition}]"] = (ch.duplicates, ch.missing[:3])
    assert not bad, bad


def test_silver_matches_postgres(lake, conn, traffic):
    bad = {}
    for c in CONTRACTS:
        names = [f.name for f in c.fields]
        db = {}
        for row in conn.execute(f"SELECT {', '.join(names)} FROM {c.table}"):
            rec = dict(zip(names, row, strict=True))
            db[tuple(rec[k] for k in c.primary_key)] = rec
        r = compare_rows(c, db, lake.silver_state(c), lake.quarantined_keys(c))
        if not r.ok:
            bad[c.dataset] = (r.missing[:3], r.extra[:3], r.different[:3])
    assert not bad, bad


def test_poison_tips_are_quarantined(lake, traffic):
    reasons = lake.quarantine_summary()
    assert reasons[("orders", "contract", "rule:tip_is_reasonable")] > 0


def test_a_deleted_order_is_gone_from_silver_and_kept_in_bronze(lake, traffic):
    oid = traffic["deleted"]
    silver = lake.silver_state(next(c for c in CONTRACTS if c.dataset == "orders"))
    assert (oid,) not in silver
    ops = [
        r["op"]
        for r in lake.rows("bronze.orders", ("op", "key_json"))
        if r["key_json"] == f'{{"order_id":{oid}}}'
    ]
    assert "c" in ops and "d" in ops and None in ops  # insert, delete, tombstone
    deletes = lake.rows("silver.cdc_deletes", ("table_name", "key_json"))
    assert {"table_name": "orders", "key_json": f'{{"order_id":{oid}}}'} in deletes
