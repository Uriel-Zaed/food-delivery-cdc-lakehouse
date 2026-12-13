"""Orders: arrivals, the lifecycle, cart edits and courier assignment.

Each order produces one INSERT, then 2-5 UPDATEs as it moves through its lifecycle, and
sometimes DELETEs of its lines (cart edits). Chaos knobs:
* late_sync_pct: the courier's phone was offline, so "delivered" reaches the database minutes
  late but carries the true delivered_at (event time). That is late data for Phase 3.
* poison_pct: a tip of 50x the subtotal. The database accepts it (it is >= 0), but it breaks a
  business rule, so the data contract should catch it downstream.
"""

from __future__ import annotations

import logging
from collections import Counter
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from simulator.catalog import DEMAND_CURVE
from simulator.geo import jitter
from simulator.models import ActiveOrder, NewOrder, OrderLine
from simulator.state_machine import TERMINAL_STATUSES, CancelReason, OrderStatus, plan_next_step

if TYPE_CHECKING:
    from simulator.engine import Simulation

log = logging.getLogger(__name__)

DELIVERY_FEES = [199, 249, 299, 349]
PROMO_CODES = ["WELCOME10", "LUNCH5", "FREEDELIVERY", "WEEKEND15"]
TIPS, TIP_WEIGHTS = [0, 100, 150, 200, 300], [50, 15, 15, 12, 8]


class OrderActor:
    def __init__(self, sim: Simulation) -> None:
        self.sim = sim
        self.active: dict[int, ActiveOrder] = {}
        self.active_by_customer: Counter[int] = Counter()
        sim.on("order_arrival", self.arrive)
        sim.on("order_step", self.step)
        sim.on("cart_edit", self.cart_edit)
        sim.on("assign_courier", self.assign_courier)

    # -- start-up -------------------------------------------------------------
    def bootstrap(self) -> None:
        """Pick up orders left in flight by a previous run, then start the arrival process."""
        sim = self.sim
        for order in sim.world.active_orders.values():
            self.active[order.order_id] = order
            if order.customer_id is not None:
                self.active_by_customer[order.customer_id] += 1
            self._schedule_step(order)
            if order.courier_id is not None:
                c = sim.world.couriers[order.courier_id]
                if order.status is OrderStatus.PICKED_UP:
                    dest, status = (order.delivery_lat, order.delivery_lon), "to_dropoff"
                else:
                    r = sim.world.restaurants[order.restaurant_id]
                    dest, status = (r.lat, r.lon), "to_pickup"
                sim.couriers.dispatch(c, order.order_id, status, dest, self._arrival_time(order))
            elif order.status is OrderStatus.ACCEPTED:
                order.accepted_at = sim.clock.now()
                sim.schedule_in(timedelta(0), "assign_courier", order_id=order.order_id)
        if sim.world.active_orders:
            log.info(
                "resumed %s in-flight orders from a previous run", len(sim.world.active_orders)
            )
        self._schedule_next_arrival()

    # -- arrivals ---------------------------------------------------------------
    def _rate_per_hour(self) -> float:
        cfg = self.sim.cfg
        return (
            cfg.orders_per_minute_peak
            * 60
            * DEMAND_CURVE[self.sim.local_hour()]
            * cfg.burst_multiplier
        )

    def _schedule_next_arrival(self) -> None:
        delay = self.sim.after_rate(self._rate_per_hour()) or timedelta(minutes=5)
        self.sim.schedule_in(delay, "order_arrival")

    def arrive(self) -> None:
        sim, rng = self.sim, self.sim.rng
        self._schedule_next_arrival()

        picked = sim.customers.random_customer()
        if picked is None:
            return
        customer_id, zone_id = picked
        open_restaurants = [
            r
            for r in sim.world.restaurants.values()
            if r.is_open
            and any(m.is_available for m in sim.world.menu.get(r.restaurant_id, {}).values())
        ]
        nearby = [r for r in open_restaurants if r.zone_id == zone_id] or open_restaurants
        if not nearby:
            return
        restaurant = rng.choice(nearby)

        available = [m for m in sim.world.menu[restaurant.restaurant_id].values() if m.is_available]
        k = min(len(available), rng.choices([1, 2, 3, 4], weights=[35, 35, 20, 10])[0])
        lines = [
            OrderLine(
                menu_item_id=m.menu_item_id,
                item_name=m.name,
                quantity=rng.choices([1, 2, 3], weights=[75, 20, 5])[0],
                unit_price_cents=m.price_cents,
            )
            for m in rng.sample(available, k)
        ]
        zone = sim.world.zones[zone_id]
        delivery_lat, delivery_lon = jitter(rng, zone.lat, zone.lon, 0.012)
        new = NewOrder(
            customer_id=customer_id,
            restaurant_id=restaurant.restaurant_id,
            subtotal_cents=sum(line.quantity * line.unit_price_cents for line in lines),
            delivery_fee_cents=rng.choice(DELIVERY_FEES),
            tip_cents=rng.choices(TIPS, weights=TIP_WEIGHTS)[0],
            delivery_lat=delivery_lat,
            delivery_lon=delivery_lon,
            placed_at=sim.clock.now(),
            lines=lines,
        )
        # Only once migration 002 added the column: the app adapts to its own schema.
        if "promo_code" in sim.world.order_columns and rng.random() < sim.cfg.promo_code_pct:
            new.promo_code = rng.choice(PROMO_CODES)
        order_id, item_ids = sim.repo.insert_order(new)
        for line, item_id in zip(lines, item_ids, strict=True):
            line.order_item_id = item_id

        order = ActiveOrder(
            order_id=order_id,
            status=OrderStatus.PLACED,
            customer_id=customer_id,
            restaurant_id=restaurant.restaurant_id,
            courier_id=None,
            subtotal_cents=new.subtotal_cents,
            delivery_lat=delivery_lat,
            delivery_lon=delivery_lon,
            lines=lines,
        )
        self.active[order_id] = order
        self.active_by_customer[customer_id] += 1
        self._schedule_step(order)

        # Some customers change their cart before the restaurant accepts.
        if len(lines) > 1 and order.next_due and rng.random() < sim.cfg.lifecycle.cart_edit:
            before_next_step = (order.next_due - sim.clock.now()) * rng.uniform(0.3, 0.9)
            sim.schedule_in(before_next_step, "cart_edit", order_id=order_id)

    # -- lifecycle ----------------------------------------------------------------
    def _schedule_step(self, order: ActiveOrder) -> None:
        step = plan_next_step(order.status, self.sim.rng, self.sim.cfg.lifecycle)
        if step is None:
            return
        order.next_due = self.sim.schedule_in(
            step.after,
            "order_step",
            order_id=order.order_id,
            to=step.to.value,
            reason=step.reason.value if step.reason else None,
        )

    def step(
        self, order_id: int, to: str, reason: str | None = None, event_at: str | None = None
    ) -> None:
        sim, rng = self.sim, self.sim.rng
        order = self.active.get(order_id)
        if order is None:
            return
        target = OrderStatus(to)
        now = sim.clock.now()

        if target is OrderStatus.PICKED_UP and order.courier_id is None:
            waited = now - (order.accepted_at or now)
            if waited < timedelta(minutes=sim.cfg.courier_wait_timeout_minutes):
                sim.schedule_in(timedelta(minutes=2), "order_step", order_id=order_id, to=to)
                return
            target, reason = OrderStatus.CANCELLED, CancelReason.NO_COURIER.value

        if (
            target is OrderStatus.DELIVERED
            and event_at is None
            and rng.random() < sim.cfg.late_sync_pct
        ):
            # Late data: the write happens later, the event time stays "now".
            delay = timedelta(minutes=rng.uniform(2, 20))
            sim.schedule_in(delay, "order_step", order_id=order_id, to=to, event_at=now.isoformat())
            return

        at = datetime.fromisoformat(event_at) if event_at else now
        tip = None
        if target is OrderStatus.DELIVERED and rng.random() < sim.cfg.poison_pct:
            tip = order.subtotal_cents * 50

        cancel_reason = CancelReason(reason) if reason else None
        if not sim.repo.transition_order(order_id, order.status, target, at, cancel_reason, tip):
            log.warning(
                "order %s was not in status %s any more; dropping it", order_id, order.status
            )
            self._finish(order, delivered=False)
            return
        order.status = target

        if target in TERMINAL_STATUSES:
            self._finish(order, delivered=target is OrderStatus.DELIVERED)
            return
        self._schedule_step(order)
        if target is OrderStatus.ACCEPTED:
            order.accepted_at = now
            self._try_assign(order)
        elif target is OrderStatus.PICKED_UP and order.courier_id is not None:
            c = sim.world.couriers[order.courier_id]
            sim.couriers.dispatch(
                c,
                order_id,
                "to_dropoff",
                (order.delivery_lat, order.delivery_lon),
                self._arrival_time(order),
            )

    def cart_edit(self, order_id: int) -> None:
        """Remove one line (a DELETE downstream) and sometimes add another, before acceptance."""
        sim, rng = self.sim, self.sim.rng
        order = self.active.get(order_id)
        if order is None or order.status is not OrderStatus.PLACED or len(order.lines) < 2:
            return
        removed = rng.choice(order.lines)
        lines = [line for line in order.lines if line is not removed]
        added = None
        if rng.random() < 0.5:
            in_cart = {line.menu_item_id for line in lines}
            options = [
                m
                for m in sim.world.menu.get(order.restaurant_id, {}).values()
                if m.is_available and m.menu_item_id not in in_cart
            ]
            if options:
                m = rng.choice(options)
                added = OrderLine(m.menu_item_id, m.name, 1, m.price_cents)
                lines.append(added)
        subtotal = sum(line.quantity * line.unit_price_cents for line in lines)
        # Guarded: only while the order is still 'placed'.
        if not sim.repo.update_order_subtotal(order_id, subtotal):
            return
        assert removed.order_item_id is not None
        sim.repo.delete_order_item(removed.order_item_id)
        if added is not None:
            added.order_item_id = sim.repo.insert_order_item(order_id, added)
        order.lines = lines
        order.subtotal_cents = subtotal

    def assign_courier(self, order_id: int) -> None:
        order = self.active.get(order_id)
        if order is not None:
            self._try_assign(order)

    # -- helpers ------------------------------------------------------------------
    def _try_assign(self, order: ActiveOrder) -> None:
        sim = self.sim
        if order.status is not OrderStatus.ACCEPTED or order.courier_id is not None:
            return
        r = sim.world.restaurants[order.restaurant_id]
        courier = sim.couriers.nearest_idle((r.lat, r.lon))
        if courier is None:
            sim.schedule_in(timedelta(minutes=1), "assign_courier", order_id=order.order_id)
            return
        if sim.repo.assign_courier(order.order_id, courier.courier_id):
            order.courier_id = courier.courier_id
            sim.couriers.dispatch(
                courier, order.order_id, "to_pickup", (r.lat, r.lon), self._arrival_time(order)
            )

    def _arrival_time(self, order: ActiveOrder) -> datetime:
        now = self.sim.clock.now()
        return (
            order.next_due
            if order.next_due and order.next_due > now
            else now + timedelta(minutes=5)
        )

    def _finish(self, order: ActiveOrder, *, delivered: bool) -> None:
        if order.courier_id is not None:
            c = self.sim.world.couriers[order.courier_id]
            drop_off = (order.delivery_lat, order.delivery_lon) if delivered else None
            self.sim.couriers.release(c, drop_off)
        self._forget(order)

    def _forget(self, order: ActiveOrder) -> None:
        self.active.pop(order.order_id, None)
        if order.customer_id is not None:
            self.active_by_customer[order.customer_id] -= 1
            if self.active_by_customer[order.customer_id] <= 0:
                del self.active_by_customer[order.customer_id]
