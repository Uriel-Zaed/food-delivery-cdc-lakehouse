"""Event scheduler: a priority queue of "what happens next, and when".

This is the heart of a discrete-event simulation. Instead of looping over every order every
second ("is it time yet?"), each entity schedules its own next event. The loop pops the
earliest one, advances the clock to it, and handles it. Cost is O(log n) per event, however
many orders are in flight.

Ties on time are broken by insertion order (``seq``), so the same seed always gives the
same sequence of events: determinism makes tests and bug reports reproducible.
"""

from __future__ import annotations

import heapq
import itertools
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass(order=True, frozen=True)
class ScheduledEvent:
    due: datetime
    seq: int
    kind: str = field(compare=False)
    payload: dict[str, Any] = field(compare=False, default_factory=dict)


class EventScheduler:
    def __init__(self) -> None:
        self._heap: list[ScheduledEvent] = []
        self._counter = itertools.count()

    def schedule(self, due: datetime, kind: str, **payload: Any) -> ScheduledEvent:
        event = ScheduledEvent(due=due, seq=next(self._counter), kind=kind, payload=payload)
        heapq.heappush(self._heap, event)
        return event

    def peek_due(self) -> datetime | None:
        return self._heap[0].due if self._heap else None

    def pop(self) -> ScheduledEvent | None:
        return heapq.heappop(self._heap) if self._heap else None

    def __len__(self) -> int:
        return len(self._heap)
