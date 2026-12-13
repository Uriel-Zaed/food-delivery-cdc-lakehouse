"""In-memory view of the app's world.

The simulator keeps a small cache of what it needs to make decisions (which restaurants are
open, which couriers are idle...). The database stays the source of truth: the cache is
loaded from it at start-up, and only changed after a write succeeds.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from simulator.state_machine import OrderStatus


@dataclass
class Zone:
    zone_id: int
    name: str
    lat: float
    lon: float


@dataclass
class Restaurant:
    restaurant_id: int
    zone_id: int
    cuisine: str
    lat: float
    lon: float
    rating: float
    is_open: bool


@dataclass
class MenuItem:
    menu_item_id: int
    restaurant_id: int
    name: str
    category: str
    price_cents: int
    is_available: bool


@dataclass
class Courier:
    courier_id: int
    zone_id: int
    status: str  # offline | idle | to_pickup | to_dropoff
    lat: float
    lon: float
    order_id: int | None = None
    # Current movement leg, used to interpolate location updates.
    leg_from: tuple[float, float] | None = None
    leg_to: tuple[float, float] | None = None
    leg_start: datetime | None = None
    leg_end: datetime | None = None
    # Bumped on every new leg so stale "move" events from an old leg are ignored.
    move_token: int = 0


@dataclass
class OrderLine:
    menu_item_id: int | None
    item_name: str
    quantity: int
    unit_price_cents: int
    order_item_id: int | None = None


@dataclass
class NewOrder:
    customer_id: int
    restaurant_id: int
    subtotal_cents: int
    delivery_fee_cents: int
    tip_cents: int
    delivery_lat: float
    delivery_lon: float
    placed_at: datetime
    lines: list[OrderLine]
    promo_code: str | None = None


@dataclass
class ActiveOrder:
    order_id: int
    status: OrderStatus
    customer_id: int | None
    restaurant_id: int
    courier_id: int | None
    subtotal_cents: int
    delivery_lat: float
    delivery_lon: float
    lines: list[OrderLine] = field(default_factory=list)
    accepted_at: datetime | None = None
    next_due: datetime | None = None


@dataclass
class World:
    zones: dict[int, Zone] = field(default_factory=dict)
    restaurants: dict[int, Restaurant] = field(default_factory=dict)
    # restaurant_id -> menu_item_id -> item
    menu: dict[int, dict[int, MenuItem]] = field(default_factory=dict)
    couriers: dict[int, Courier] = field(default_factory=dict)
    # customer_id -> zone_id
    customers: dict[int, int] = field(default_factory=dict)
    # Columns of app.orders, so the app can use new columns only once a migration added them.
    order_columns: set[str] = field(default_factory=set)
    # Orders still in flight when the simulator (re)starts.
    active_orders: dict[int, ActiveOrder] = field(default_factory=dict)
