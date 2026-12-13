from datetime import timedelta

import pytest

from simulator.clock import SimClock
from simulator.scheduler import EventScheduler

from .conftest import START


def test_events_come_out_in_time_order_and_fifo_on_ties():
    s = EventScheduler()
    s.schedule(START + timedelta(minutes=5), "late")
    s.schedule(START, "first")
    s.schedule(START, "second")
    s.schedule(START + timedelta(minutes=1), "middle")
    assert s.peek_due() == START
    assert [s.pop().kind for _ in range(4)] == ["first", "second", "middle", "late"]
    assert s.pop() is None
    assert len(s) == 0


def test_virtual_clock_jumps_and_never_goes_back():
    clock = SimClock(START, speed=0)
    clock.advance_to(START + timedelta(hours=1))
    assert clock.now() == START + timedelta(hours=1)
    clock.advance_to(START)
    assert clock.now() == START + timedelta(hours=1)


def test_real_time_clock_sleeps_scaled_by_speed():
    fake_time = [100.0]
    slept: list[float] = []

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        fake_time[0] += seconds

    clock = SimClock(START, speed=60, sleep=sleep, monotonic=lambda: fake_time[0])
    clock.advance_to(START + timedelta(minutes=10))  # 600 sim-seconds at 60x = 10 real seconds
    assert slept == [pytest.approx(10.0)]
    assert clock.now() == START + timedelta(minutes=10)
    clock.advance_to(START + timedelta(minutes=5))  # already in the past: no sleep
    assert len(slept) == 1


def test_clock_rejects_naive_start():
    with pytest.raises(ValueError):
        SimClock(START.replace(tzinfo=None), speed=1)
