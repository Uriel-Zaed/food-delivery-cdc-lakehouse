"""Simulated clock.

Two modes:
* ``speed > 0``: simulated time = start + real elapsed time x speed. ``advance_to`` sleeps
  until the target simulated time comes around.
* ``speed == 0`` ("virtual"): time jumps straight to the next event. Used by tests and
  backfills: two simulated hours take a few seconds.

Time is injected (``sleep`` and ``monotonic``) so tests never really sleep.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import datetime, timedelta


class SimClock:
    def __init__(
        self,
        start: datetime,
        speed: float,
        *,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        if start.tzinfo is None:
            raise ValueError("start must be timezone-aware")
        if speed < 0:
            raise ValueError("speed must be >= 0")
        self.start = start
        self.speed = speed
        self._sleep = sleep
        self._monotonic = monotonic
        self._t0 = monotonic()
        self._virtual_now = start

    @property
    def is_virtual(self) -> bool:
        return self.speed == 0

    def now(self) -> datetime:
        if self.is_virtual:
            return self._virtual_now
        return self.start + timedelta(seconds=(self._monotonic() - self._t0) * self.speed)

    def advance_to(self, target: datetime) -> None:
        """Block until simulated time reaches ``target`` (never moves backwards)."""
        if self.is_virtual:
            self._virtual_now = max(self._virtual_now, target)
            return
        wait_real_seconds = (target - self.now()).total_seconds() / self.speed
        if wait_real_seconds > 0:
            self._sleep(wait_real_seconds)
