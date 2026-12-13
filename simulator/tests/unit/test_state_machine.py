import random
from itertools import product

import pytest

from simulator.config import LifecycleProbabilities
from simulator.state_machine import (
    ALLOWED_TRANSITIONS,
    TERMINAL_STATUSES,
    CancelReason,
    IllegalTransitionError,
    OrderStatus,
    can_transition,
    check_transition,
    plan_next_step,
)

LEGAL = {
    (OrderStatus.PLACED, OrderStatus.ACCEPTED),
    (OrderStatus.PLACED, OrderStatus.CANCELLED),
    (OrderStatus.ACCEPTED, OrderStatus.PICKED_UP),
    (OrderStatus.ACCEPTED, OrderStatus.CANCELLED),
    (OrderStatus.PICKED_UP, OrderStatus.DELIVERED),
    (OrderStatus.PICKED_UP, OrderStatus.CANCELLED),
}


@pytest.mark.parametrize(("current", "target"), list(product(OrderStatus, OrderStatus)))
def test_every_pair_of_statuses(current, target):
    assert can_transition(current, target) == ((current, target) in LEGAL)
    if (current, target) in LEGAL:
        check_transition(current, target)
    else:
        with pytest.raises(IllegalTransitionError):
            check_transition(current, target)


def test_terminal_statuses():
    assert {OrderStatus.DELIVERED, OrderStatus.CANCELLED} == TERMINAL_STATUSES
    for status in TERMINAL_STATUSES:
        assert plan_next_step(status, random.Random(1), LifecycleProbabilities()) is None


def test_planned_steps_are_always_legal():
    rng, p = random.Random(7), LifecycleProbabilities()
    for _ in range(2_000):
        for status in ALLOWED_TRANSITIONS:
            step = plan_next_step(status, rng, p)
            if step is not None:
                assert can_transition(status, step.to)
                assert step.after.total_seconds() > 0
                assert (step.to is OrderStatus.CANCELLED) == (step.reason is not None)


def test_probability_one_forces_the_unhappy_path():
    p = LifecycleProbabilities(customer_cancel=1.0, restaurant_cancel=1.0, delivery_failed=1.0)
    rng = random.Random(0)
    assert plan_next_step(OrderStatus.PLACED, rng, p).reason is CancelReason.CUSTOMER_CANCELLED
    assert plan_next_step(OrderStatus.ACCEPTED, rng, p).reason is CancelReason.RESTAURANT_CANCELLED
    assert plan_next_step(OrderStatus.PICKED_UP, rng, p).reason is CancelReason.DELIVERY_FAILED


def test_probability_zero_is_the_happy_path():
    p = LifecycleProbabilities(
        customer_cancel=0, restaurant_reject=0, restaurant_cancel=0, delivery_failed=0
    )
    rng = random.Random(0)
    assert plan_next_step(OrderStatus.PLACED, rng, p).to is OrderStatus.ACCEPTED
    assert plan_next_step(OrderStatus.ACCEPTED, rng, p).to is OrderStatus.PICKED_UP
    assert plan_next_step(OrderStatus.PICKED_UP, rng, p).to is OrderStatus.DELIVERED


def test_cancellation_rate_matches_config():
    p, rng = LifecycleProbabilities(), random.Random(123)
    n = 20_000
    cancelled = sum(
        plan_next_step(OrderStatus.PLACED, rng, p).to is OrderStatus.CANCELLED for _ in range(n)
    )
    expected = p.customer_cancel + p.restaurant_reject
    assert abs(cancelled / n - expected) < 0.01
