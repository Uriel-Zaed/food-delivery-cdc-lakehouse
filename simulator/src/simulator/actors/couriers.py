"""Couriers: shifts (online/offline), dispatch, and location pings while moving.

Location pings are the highest-volume change in the app: one row per courier, overwritten
every few seconds. Downstream, that is the classic "keep only the latest version per key" case.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from simulator.geo import distance2, interpolate, jitter
from simulator.models import Courier

if TYPE_CHECKING:
    from simulator.engine import Simulation


class CourierActor:
    def __init__(self, sim: Simulation) -> None:
        self.sim = sim
        sim.on("courier_shift", self.shift)
        sim.on("courier_move", self.move)

    def _minutes(self, low: float, high: float) -> timedelta:
        return timedelta(minutes=self.sim.rng.uniform(low, high))

    def bootstrap(self) -> None:
        sim = self.sim
        busy = {o.courier_id for o in sim.world.active_orders.values() if o.courier_id}
        for c in sim.world.couriers.values():
            if c.courier_id in busy:
                continue  # the order actor restores these
            if c.status != "offline":
                # Left online by a previous run without an order: they are simply idle now.
                if c.status != "idle":
                    sim.repo.set_courier_status(c.courier_id, "idle")
                    c.status = "idle"
                sim.schedule_in(self._minutes(60, 240), "courier_shift", courier_id=c.courier_id)
            elif sim.rng.random() < sim.cfg.courier_online_share:
                sim.schedule_in(self._minutes(0, 2), "courier_shift", courier_id=c.courier_id)
            else:
                sim.schedule_in(self._minutes(30, 180), "courier_shift", courier_id=c.courier_id)

    # -- events ---------------------------------------------------------------
    def shift(self, courier_id: int) -> None:
        """Toggle a courier between offline and idle. Busy couriers finish their order first."""
        sim = self.sim
        c = sim.world.couriers[courier_id]
        if c.status == "offline":
            zone = sim.world.zones[c.zone_id]
            c.lat, c.lon = jitter(sim.rng, zone.lat, zone.lon, 0.01)
            sim.repo.set_courier_status(courier_id, "idle")
            sim.repo.upsert_courier_location(courier_id, c.lat, c.lon, sim.clock.now())
            c.status = "idle"
            sim.schedule_in(self._minutes(120, 360), "courier_shift", courier_id=courier_id)
        elif c.status == "idle":
            sim.repo.set_courier_status(courier_id, "offline")
            c.status = "offline"
            sim.schedule_in(self._minutes(30, 180), "courier_shift", courier_id=courier_id)
        else:
            sim.schedule_in(timedelta(minutes=5), "courier_shift", courier_id=courier_id)

    def move(self, courier_id: int, token: int) -> None:
        sim = self.sim
        c = sim.world.couriers[courier_id]
        if token != c.move_token or c.leg_to is None or c.leg_from is None:
            return  # a newer leg replaced this one
        assert c.leg_start is not None and c.leg_end is not None
        now = sim.clock.now()
        total = (c.leg_end - c.leg_start).total_seconds()
        fraction = 1.0 if total <= 0 else (now - c.leg_start).total_seconds() / total
        c.lat, c.lon = interpolate(c.leg_from, c.leg_to, fraction)
        sim.repo.upsert_courier_location(courier_id, c.lat, c.lon, now)
        if fraction < 1.0:
            self._schedule_move(c)

    # -- used by the order actor -------------------------------------------------
    def nearest_idle(self, point: tuple[float, float]) -> Courier | None:
        idle = [c for c in self.sim.world.couriers.values() if c.status == "idle"]
        if not idle:
            return None
        return min(idle, key=lambda c: (distance2((c.lat, c.lon), point), c.courier_id))

    def dispatch(
        self, c: Courier, order_id: int, status: str, dest: tuple[float, float], arrive_at: datetime
    ) -> None:
        """Send a courier somewhere for an order (status: to_pickup or to_dropoff)."""
        self.sim.repo.set_courier_status(c.courier_id, status)
        c.status = status
        c.order_id = order_id
        self._start_leg(c, dest, arrive_at)

    def release(self, c: Courier, at_point: tuple[float, float] | None) -> None:
        """The courier's order is over: they become idle where they are (or at the drop-off)."""
        sim = self.sim
        c.move_token += 1
        c.leg_from = c.leg_to = None
        c.leg_start = c.leg_end = None
        c.order_id = None
        if at_point is not None:
            c.lat, c.lon = at_point
            sim.repo.upsert_courier_location(c.courier_id, c.lat, c.lon, sim.clock.now())
        sim.repo.set_courier_status(c.courier_id, "idle")
        c.status = "idle"

    def _start_leg(self, c: Courier, dest: tuple[float, float], arrive_at: datetime) -> None:
        now = self.sim.clock.now()
        c.move_token += 1
        c.leg_from = (c.lat, c.lon)
        c.leg_to = dest
        c.leg_start = now
        c.leg_end = max(arrive_at, now + timedelta(seconds=1))
        self._schedule_move(c)

    def _schedule_move(self, c: Courier) -> None:
        self.sim.schedule_in(
            timedelta(seconds=self.sim.cfg.location_interval_seconds),
            "courier_move",
            courier_id=c.courier_id,
            token=c.move_token,
        )
