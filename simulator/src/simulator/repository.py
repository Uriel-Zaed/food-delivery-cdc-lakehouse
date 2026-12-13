"""The simulator's only way to touch storage.

``Repository`` is a Protocol (an interface). The engine depends on it, not on Postgres:
* ``PostgresRepository`` (``simulator.postgres``) is the real one.
* ``InMemoryRepository`` (below) backs fast unit tests and enforces the same guards.

Every write that changes an order's status is *guarded*: ``UPDATE ... WHERE status = <expected>``.
If someone else already moved the order on, zero rows match and nothing happens. That is
optimistic concurrency, the standard way an app avoids double transitions without locks.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime
from typing import Protocol

from simulator.models import ActiveOrder, MenuItem, NewOrder, OrderLine, World
from simulator.state_machine import CancelReason, OrderStatus, check_transition


class Repository(Protocol):
    op_counts: Counter[str]

    def load_world(self) -> World: ...
    def transaction(self) -> Iterator[None]: ...

    # orders
    def insert_order(self, order: NewOrder) -> tuple[int, list[int]]: ...
    def update_order_subtotal(self, order_id: int, subtotal_cents: int) -> bool: ...
    def insert_order_item(self, order_id: int, line: OrderLine) -> int: ...
    def delete_order_item(self, order_item_id: int) -> None: ...
    def transition_order(
        self,
        order_id: int,
        expected: OrderStatus,
        target: OrderStatus,
        at: datetime,
        cancel_reason: CancelReason | None = None,
        tip_cents: int | None = None,
    ) -> bool: ...
    def assign_courier(self, order_id: int, courier_id: int) -> bool: ...

    # couriers
    def set_courier_status(self, courier_id: int, status: str) -> None: ...
    def upsert_courier_location(
        self, courier_id: int, lat: float, lon: float, at: datetime
    ) -> None: ...

    # menus
    def update_menu_price(self, menu_item_id: int, price_cents: int) -> None: ...
    def set_menu_available(self, menu_item_id: int, is_available: bool) -> None: ...
    def insert_menu_item(self, item: MenuItem) -> int: ...
    def delete_menu_item(self, menu_item_id: int) -> None: ...

    # customers
    def insert_customer(self, full_name: str, email: str, phone: str, zone_id: int) -> int: ...
    def update_customer_zone(self, customer_id: int, zone_id: int) -> None: ...
    def delete_customer(self, customer_id: int) -> None: ...

    # restaurants
    def set_restaurant_open(self, restaurant_id: int, is_open: bool) -> None: ...
    def set_restaurant_rating(self, restaurant_id: int, rating: float) -> None: ...


class InMemoryRepository:
    """Dict-backed repository with the same guard semantics as Postgres. For unit tests."""

    def __init__(self, world: World) -> None:
        self._world = world
        self.op_counts: Counter[str] = Counter()
        self.order_status: dict[int, OrderStatus] = {}
        self.order_courier: dict[int, int | None] = {}
        self.order_lines: dict[int, int] = {}  # order_item_id -> order_id
        self.courier_status: dict[int, str] = {
            c.courier_id: c.status for c in world.couriers.values()
        }
        self.transitions: list[tuple[int, OrderStatus, OrderStatus]] = []
        self._next_id = 1_000_000

    def _id(self) -> int:
        self._next_id += 1
        return self._next_id

    def load_world(self) -> World:
        # Hand out copies so the engine's cache is independent from "storage".
        w = self._world
        return World(
            zones=dict(w.zones),
            restaurants={k: replace(v) for k, v in w.restaurants.items()},
            menu={r: {k: replace(v) for k, v in items.items()} for r, items in w.menu.items()},
            couriers={k: replace(v) for k, v in w.couriers.items()},
            customers=dict(w.customers),
            active_orders={},
        )

    @contextmanager
    def transaction(self) -> Iterator[None]:
        yield

    def insert_order(self, order: NewOrder) -> tuple[int, list[int]]:
        order_id = self._id()
        self.order_status[order_id] = OrderStatus.PLACED
        self.order_courier[order_id] = None
        item_ids = []
        for _ in order.lines:
            item_id = self._id()
            self.order_lines[item_id] = order_id
            item_ids.append(item_id)
        self.op_counts["orders.insert"] += 1
        self.op_counts["order_items.insert"] += len(item_ids)
        return order_id, item_ids

    def update_order_subtotal(self, order_id: int, subtotal_cents: int) -> bool:
        if self.order_status.get(order_id) is not OrderStatus.PLACED:
            return False
        self.op_counts["orders.update"] += 1
        return True

    def insert_order_item(self, order_id: int, line: OrderLine) -> int:
        item_id = self._id()
        self.order_lines[item_id] = order_id
        self.op_counts["order_items.insert"] += 1
        return item_id

    def delete_order_item(self, order_item_id: int) -> None:
        self.order_lines.pop(order_item_id)
        self.op_counts["order_items.delete"] += 1

    def transition_order(
        self,
        order_id: int,
        expected: OrderStatus,
        target: OrderStatus,
        at: datetime,
        cancel_reason: CancelReason | None = None,
        tip_cents: int | None = None,
    ) -> bool:
        check_transition(expected, target)
        if self.order_status.get(order_id) is not expected:
            return False
        if target is OrderStatus.PICKED_UP and self.order_courier.get(order_id) is None:
            raise AssertionError("pickup without courier")
        self.order_status[order_id] = target
        self.transitions.append((order_id, expected, target))
        self.op_counts["orders.update"] += 1
        return True

    def assign_courier(self, order_id: int, courier_id: int) -> bool:
        if self.order_status.get(order_id) is not OrderStatus.ACCEPTED:
            return False
        if self.order_courier.get(order_id) is not None:
            return False
        self.order_courier[order_id] = courier_id
        self.op_counts["orders.update"] += 1
        return True

    def set_courier_status(self, courier_id: int, status: str) -> None:
        self.courier_status[courier_id] = status
        self.op_counts["couriers.update"] += 1

    def upsert_courier_location(
        self, courier_id: int, lat: float, lon: float, at: datetime
    ) -> None:
        self.op_counts["courier_locations.upsert"] += 1

    def update_menu_price(self, menu_item_id: int, price_cents: int) -> None:
        self.op_counts["menu_items.update"] += 1

    def set_menu_available(self, menu_item_id: int, is_available: bool) -> None:
        self.op_counts["menu_items.update"] += 1

    def insert_menu_item(self, item: MenuItem) -> int:
        self.op_counts["menu_items.insert"] += 1
        return self._id()

    def delete_menu_item(self, menu_item_id: int) -> None:
        self.op_counts["menu_items.delete"] += 1

    def insert_customer(self, full_name: str, email: str, phone: str, zone_id: int) -> int:
        self.op_counts["customers.insert"] += 1
        return self._id()

    def update_customer_zone(self, customer_id: int, zone_id: int) -> None:
        self.op_counts["customers.update"] += 1

    def delete_customer(self, customer_id: int) -> None:
        self.op_counts["customers.delete"] += 1

    def set_restaurant_open(self, restaurant_id: int, is_open: bool) -> None:
        self.op_counts["restaurants.update"] += 1

    def set_restaurant_rating(self, restaurant_id: int, rating: float) -> None:
        self.op_counts["restaurants.update"] += 1


__all__ = ["ActiveOrder", "InMemoryRepository", "Repository"]
