"""Run the simulator against real Postgres, then check business invariants with SQL.

These checks are the seed of the data-quality tests in Phase 4: the same rules, written
once here against the source and later against the lakehouse.
"""

from datetime import UTC, datetime, timedelta

import pytest

from simulator.clock import SimClock
from simulator.config import SimConfig
from simulator.engine import Simulation
from simulator.postgres import PostgresRepository

pytestmark = pytest.mark.integration

START = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)  # 11:00 Amsterdam, lunch rush ahead

# Each query returns the rows that BREAK a rule. An empty result means the rule holds.
INVARIANTS = {
    "lifecycle timestamps are in order": """
        SELECT order_id FROM app.orders
        WHERE accepted_at < placed_at OR picked_up_at < accepted_at OR delivered_at < picked_up_at
           OR cancelled_at < placed_at""",
    "delivered orders went through every step with a courier": """
        SELECT order_id FROM app.orders
        WHERE status = 'delivered'
          AND (accepted_at IS NULL OR picked_up_at IS NULL OR courier_id IS NULL)""",
    "status matches its timestamp": """
        SELECT order_id FROM app.orders
        WHERE (status = 'accepted' AND accepted_at IS NULL)
           OR (status = 'picked_up' AND picked_up_at IS NULL)""",
    "every order has at least one line": """
        SELECT o.order_id FROM app.orders o
        LEFT JOIN app.order_items i USING (order_id)
        GROUP BY o.order_id HAVING count(i.order_item_id) = 0""",
    "subtotal equals the sum of the lines": """
        SELECT o.order_id FROM app.orders o JOIN app.order_items i USING (order_id)
        GROUP BY o.order_id, o.subtotal_cents
        HAVING o.subtotal_cents <> sum(i.quantity * i.unit_price_cents)""",
    "no courier works two orders at once": """
        SELECT courier_id FROM app.orders
        WHERE status IN ('accepted', 'picked_up') AND courier_id IS NOT NULL
        GROUP BY courier_id HAVING count(*) > 1""",
    "a busy courier has an active order": """
        SELECT c.courier_id FROM app.couriers c
        WHERE c.status IN ('to_pickup', 'to_dropoff')
          AND NOT EXISTS (SELECT 1 FROM app.orders o
                          WHERE o.courier_id = c.courier_id
                            AND o.status IN ('accepted', 'picked_up'))""",
    "no tip breaks the business rule (poison is off)": """
        SELECT order_id FROM app.orders WHERE tip_cents > 10 * subtotal_cents""",
}


def simulate(conn, minutes: float, start: datetime = START, **overrides):
    cfg = SimConfig(speed=0, duration_minutes=minutes, **overrides)
    sim = Simulation(cfg, PostgresRepository(conn), SimClock(start, speed=0))
    return sim.run()


def assert_invariants(conn):
    broken = {name: rows for name, q in INVARIANTS.items() if (rows := conn.execute(q).fetchall())}
    assert not broken, broken


def test_two_simulated_hours_keep_every_invariant(seeded):
    summary = simulate(seeded, 120)
    assert summary.errors == 0
    assert_invariants(seeded)

    ops = summary.op_counts
    assert ops["orders.insert"] > 100
    assert ops["orders.update"] > 2 * ops["orders.insert"]
    deletes = sum(v for k, v in ops.items() if k.endswith(".delete"))
    assert deletes > 0, "the simulator must produce real DELETEs for CDC"

    statuses = dict(
        seeded.execute("SELECT status, count(*) FROM app.orders GROUP BY status").fetchall()
    )
    assert statuses.get("delivered", 0) > 0
    assert statuses.get("cancelled", 0) > 0


def test_restart_resumes_in_flight_orders(seeded):
    """Stop mid-run and start again: in-flight orders must finish, nothing gets stuck."""
    assert simulate(seeded, 45).errors == 0
    in_flight = seeded.execute(
        "SELECT count(*) FROM app.orders WHERE status IN ('placed', 'accepted', 'picked_up')"
    ).fetchone()[0]
    assert in_flight > 0

    # A restart continues from "now", which is where the first run stopped.
    assert simulate(seeded, 120, start=START + timedelta(minutes=45)).errors == 0
    assert_invariants(seeded)
    # Orders in flight at the restart have had 2 hours to finish.
    stuck = seeded.execute(
        """SELECT count(*) FROM app.orders
           WHERE status IN ('placed', 'accepted', 'picked_up')
             AND placed_at < %s::timestamptz + interval '45 minutes'""",
        (START,),
    ).fetchone()[0]
    assert stuck == 0


def test_chaos_knobs_produce_late_and_poison_data(seeded):
    summary = simulate(seeded, 90, late_sync_pct=0.5, poison_pct=0.2)
    assert summary.errors == 0
    poisoned = seeded.execute(
        "SELECT count(*) FROM app.orders WHERE tip_cents > 10 * subtotal_cents"
    ).fetchone()[0]
    assert poisoned > 0
    # Late sync writes delivered_at in the past; the lifecycle order must still hold.
    broken = seeded.execute(INVARIANTS["lifecycle timestamps are in order"]).fetchall()
    assert broken == []
