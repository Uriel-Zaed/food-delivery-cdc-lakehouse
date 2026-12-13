"""Order lifecycle as a pure state machine (no database, no clock).

    placed --> accepted --> picked_up --> delivered
       |           |            |
       +-----------+------------+--> cancelled

Keeping the rules pure means they are unit-tested in milliseconds, and the same rules can be
reused later as a data-quality check ("no order went delivered -> placed").
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum

from simulator.config import LifecycleProbabilities


class OrderStatus(StrEnum):
    PLACED = "placed"
    ACCEPTED = "accepted"
    PICKED_UP = "picked_up"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"


class CancelReason(StrEnum):
    CUSTOMER_CANCELLED = "customer_cancelled"
    RESTAURANT_REJECTED = "restaurant_rejected"
    RESTAURANT_CANCELLED = "restaurant_cancelled"
    NO_COURIER = "no_courier"
    DELIVERY_FAILED = "delivery_failed"


ALLOWED_TRANSITIONS: dict[OrderStatus, frozenset[OrderStatus]] = {
    OrderStatus.PLACED: frozenset({OrderStatus.ACCEPTED, OrderStatus.CANCELLED}),
    OrderStatus.ACCEPTED: frozenset({OrderStatus.PICKED_UP, OrderStatus.CANCELLED}),
    OrderStatus.PICKED_UP: frozenset({OrderStatus.DELIVERED, OrderStatus.CANCELLED}),
    OrderStatus.DELIVERED: frozenset(),
    OrderStatus.CANCELLED: frozenset(),
}

TERMINAL_STATUSES = frozenset(s for s, nxt in ALLOWED_TRANSITIONS.items() if not nxt)

# Which timestamp column each status sets.
STATUS_TIMESTAMP_COLUMN: dict[OrderStatus, str] = {
    OrderStatus.PLACED: "placed_at",
    OrderStatus.ACCEPTED: "accepted_at",
    OrderStatus.PICKED_UP: "picked_up_at",
    OrderStatus.DELIVERED: "delivered_at",
    OrderStatus.CANCELLED: "cancelled_at",
}


class IllegalTransitionError(ValueError):
    pass


def can_transition(current: OrderStatus, target: OrderStatus) -> bool:
    return target in ALLOWED_TRANSITIONS[current]


def check_transition(current: OrderStatus, target: OrderStatus) -> None:
    if not can_transition(current, target):
        raise IllegalTransitionError(f"illegal order transition {current} -> {target}")


@dataclass(frozen=True)
class Step:
    """The next thing that will happen to an order, and how long until it does."""

    to: OrderStatus
    after: timedelta
    reason: CancelReason | None = None


def _minutes(rng: random.Random, low: float, high: float) -> timedelta:
    return timedelta(minutes=rng.uniform(low, high))


def plan_next_step(
    current: OrderStatus, rng: random.Random, p: LifecycleProbabilities
) -> Step | None:
    """Decide the order's next transition. Returns None for terminal statuses."""
    roll = rng.random()
    if current is OrderStatus.PLACED:
        if roll < p.customer_cancel:
            return Step(
                OrderStatus.CANCELLED, _minutes(rng, 0.5, 3), CancelReason.CUSTOMER_CANCELLED
            )
        if roll < p.customer_cancel + p.restaurant_reject:
            return Step(
                OrderStatus.CANCELLED, _minutes(rng, 1, 4), CancelReason.RESTAURANT_REJECTED
            )
        return Step(OrderStatus.ACCEPTED, _minutes(rng, 1, 4))
    if current is OrderStatus.ACCEPTED:
        # Covers food preparation plus the courier riding to the restaurant.
        if roll < p.restaurant_cancel:
            return Step(
                OrderStatus.CANCELLED, _minutes(rng, 2, 10), CancelReason.RESTAURANT_CANCELLED
            )
        return Step(OrderStatus.PICKED_UP, _minutes(rng, 5, 15))
    if current is OrderStatus.PICKED_UP:
        if roll < p.delivery_failed:
            return Step(OrderStatus.CANCELLED, _minutes(rng, 10, 30), CancelReason.DELIVERY_FAILED)
        return Step(OrderStatus.DELIVERED, _minutes(rng, 5, 20))
    return None
