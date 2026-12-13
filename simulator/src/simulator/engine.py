"""The simulation loop.

    pop earliest event -> advance clock to its time -> handle it (one DB transaction)
      -> the handler schedules follow-up events -> repeat

Actors (orders, couriers, menus, customers, restaurants) own the domain rules; this module
only owns time, randomness and dispatch.
"""

from __future__ import annotations

import logging
import random
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from faker import Faker

from simulator.actors.couriers import CourierActor
from simulator.actors.customers import CustomerActor
from simulator.actors.menus import MenuActor
from simulator.actors.orders import OrderActor
from simulator.actors.restaurants import RestaurantActor
from simulator.clock import SimClock
from simulator.config import SimConfig
from simulator.repository import Repository
from simulator.scheduler import EventScheduler, ScheduledEvent

log = logging.getLogger(__name__)

Handler = Callable[..., None]


@dataclass
class RunSummary:
    events: int = 0
    errors: int = 0
    sim_start: datetime | None = None
    sim_end: datetime | None = None
    event_counts: Counter[str] = field(default_factory=Counter)
    op_counts: Counter[str] = field(default_factory=Counter)


class Simulation:
    def __init__(self, cfg: SimConfig, repo: Repository, clock: SimClock) -> None:
        self.cfg = cfg
        self.repo = repo
        self.clock = clock
        self.rng = random.Random(cfg.seed)
        self.faker = Faker("nl_NL")
        self.faker.seed_instance(cfg.seed)
        self.tz = ZoneInfo(cfg.timezone)
        self.scheduler = EventScheduler()
        self.world = repo.load_world()
        self.summary = RunSummary()
        self._handlers: dict[str, Handler] = {}

        self.couriers = CourierActor(self)
        self.orders = OrderActor(self)
        self.menus = MenuActor(self)
        self.customers = CustomerActor(self)
        self.restaurants = RestaurantActor(self)
        self.on("progress_log", self._log_progress)

    # -- wiring ---------------------------------------------------------------
    def on(self, kind: str, handler: Handler) -> None:
        if kind in self._handlers:
            raise ValueError(f"duplicate handler for {kind}")
        self._handlers[kind] = handler

    def schedule_in(self, delay: timedelta, kind: str, **payload: Any) -> datetime:
        due = self.clock.now() + delay
        self.scheduler.schedule(due, kind, **payload)
        return due

    def after_rate(self, events_per_hour: float) -> timedelta | None:
        """Waiting time until the next event of a Poisson process (None if the rate is 0)."""
        if events_per_hour <= 0:
            return None
        return timedelta(hours=self.rng.expovariate(events_per_hour))

    def local_hour(self) -> int:
        return self.clock.now().astimezone(self.tz).hour

    # -- running --------------------------------------------------------------
    def bootstrap(self) -> None:
        with self.repo.transaction():
            self.couriers.bootstrap()
            self.orders.bootstrap()
        self.menus.bootstrap()
        self.customers.bootstrap()
        self.restaurants.bootstrap()
        self.schedule_in(timedelta(minutes=self.cfg.log_every_minutes), "progress_log")

    def run(self) -> RunSummary:
        self.bootstrap()
        start = self.clock.now()
        end = (
            start + timedelta(minutes=self.cfg.duration_minutes)
            if self.cfg.duration_minutes
            else None
        )
        self.summary.sim_start = start
        log.info(
            "simulation started: sim_time=%s speed=%s duration_min=%s seed=%s",
            start.isoformat(timespec="seconds"),
            self.cfg.speed,
            self.cfg.duration_minutes,
            self.cfg.seed,
        )
        while (event := self.scheduler.pop()) is not None:
            if end is not None and event.due > end:
                self.clock.advance_to(end)
                break
            self.clock.advance_to(event.due)
            self._dispatch(event)
        self.summary.sim_end = self.clock.now()
        self.summary.op_counts = Counter(self.repo.op_counts)
        log.info(
            "simulation finished: events=%s errors=%s", self.summary.events, self.summary.errors
        )
        return self.summary

    def _dispatch(self, event: ScheduledEvent) -> None:
        handler = self._handlers[event.kind]
        try:
            # One event = one database transaction: all its writes commit together or not at all.
            with self.repo.transaction():
                handler(**event.payload)
        except Exception:
            self.summary.errors += 1
            log.exception("event %s failed (payload=%s)", event.kind, event.payload)
        self.summary.events += 1
        self.summary.event_counts[event.kind] += 1

    def _log_progress(self) -> None:
        ops = self.repo.op_counts
        log.info(
            "sim_time=%s in_flight_orders=%s couriers_busy=%s inserts=%s updates=%s deletes=%s",
            self.clock.now().astimezone(self.tz).strftime("%a %H:%M"),
            len(self.orders.active),
            sum(1 for c in self.world.couriers.values() if c.order_id is not None),
            sum(v for k, v in ops.items() if k.endswith(".insert")),
            sum(v for k, v in ops.items() if k.endswith((".update", ".upsert"))),
            sum(v for k, v in ops.items() if k.endswith(".delete")),
        )
        self.schedule_in(timedelta(minutes=self.cfg.log_every_minutes), "progress_log")
