"""Restaurants: open/close toggles and rating drift."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from simulator.engine import Simulation

MIN_OPEN_SHARE = 0.6


class RestaurantActor:
    def __init__(self, sim: Simulation) -> None:
        self.sim = sim
        sim.on("restaurant_change", self.change)

    def bootstrap(self) -> None:
        self._schedule_next()

    def _schedule_next(self) -> None:
        delay = self.sim.after_rate(self.sim.cfg.restaurant_changes_per_hour)
        if delay is not None:
            self.sim.schedule_in(delay, "restaurant_change")

    def change(self) -> None:
        sim, rng = self.sim, self.sim.rng
        self._schedule_next()
        restaurants = list(sim.world.restaurants.values())
        if not restaurants:
            return
        r = rng.choice(restaurants)
        if rng.random() < 0.7:
            open_count = sum(1 for x in restaurants if x.is_open)
            closing = r.is_open
            if closing and (open_count - 1) < MIN_OPEN_SHARE * len(restaurants):
                return  # keep enough of the city open
            sim.repo.set_restaurant_open(r.restaurant_id, not r.is_open)
            r.is_open = not r.is_open
        else:
            rating = round(min(5.0, max(1.0, r.rating + rng.choice([-0.1, 0.1]))), 1)
            if rating != r.rating:
                sim.repo.set_restaurant_rating(r.restaurant_id, rating)
                r.rating = rating
