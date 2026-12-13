"""Whole-simulation tests on the in-memory repository: fast, no database."""

from simulator.clock import SimClock
from simulator.config import SimConfig
from simulator.engine import Simulation
from simulator.repository import InMemoryRepository
from simulator.state_machine import OrderStatus

from .conftest import START, build_world


def run(hours: float = 4, **overrides):
    cfg = SimConfig(speed=0, duration_minutes=hours * 60, **overrides)
    repo = InMemoryRepository(build_world())
    sim = Simulation(cfg, repo, SimClock(START, speed=0))
    summary = sim.run()
    return sim, repo, summary


def test_runs_without_errors_and_produces_inserts_updates_and_deletes():
    _, repo, summary = run()
    assert summary.errors == 0
    ops = repo.op_counts
    assert ops["orders.insert"] > 500
    assert ops["orders.update"] > ops["orders.insert"]
    assert ops["courier_locations.upsert"] > 0
    assert ops["order_items.delete"] > 0
    assert ops["menu_items.update"] > 0
    assert ops["customers.insert"] > 0
    assert ops["customers.delete"] > 0


def test_every_order_follows_the_state_machine():
    _, repo, _ = run()
    # The in-memory repo rejects illegal transitions, so here we check the outcome:
    statuses = set(repo.order_status.values())
    assert OrderStatus.DELIVERED in statuses
    assert OrderStatus.CANCELLED in statuses
    delivered = [o for o, s in repo.order_status.items() if s is OrderStatus.DELIVERED]
    assert all(repo.order_courier[o] is not None for o in delivered)


def test_same_seed_same_history_different_seed_different_history():
    _, a, _ = run(hours=2, seed=7)
    _, b, _ = run(hours=2, seed=7)
    _, c, _ = run(hours=2, seed=8)
    assert a.transitions == b.transitions
    assert a.op_counts == b.op_counts
    assert a.transitions != c.transitions


def test_couriers_end_free_after_their_orders():
    sim, _, _ = run(hours=3)
    busy_couriers = {c.order_id for c in sim.world.couriers.values() if c.order_id is not None}
    assert busy_couriers <= set(sim.orders.active)


def test_burst_multiplies_order_volume():
    _, normal, _ = run(hours=1)
    _, burst, _ = run(hours=1, burst_multiplier=5)
    assert burst.op_counts["orders.insert"] > 3 * normal.op_counts["orders.insert"]


def test_late_sync_still_delivers_orders():
    _, repo, summary = run(hours=3, late_sync_pct=1.0)
    assert summary.errors == 0
    assert OrderStatus.DELIVERED in set(repo.order_status.values())
