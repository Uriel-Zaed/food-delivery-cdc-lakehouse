"""Menus: price changes, availability toggles, new dishes and removed dishes.

Price changes are what makes ``dim_menu_item`` a slowly changing dimension (SCD2) in Phase 4.
Removed dishes are hard DELETEs; old order lines keep their own copy of name and price.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from simulator.catalog import DISHES, DRINKS
from simulator.models import MenuItem

if TYPE_CHECKING:
    from simulator.engine import Simulation

MIN_MENU_SIZE = 8
MIN_AVAILABLE = 3


class MenuActor:
    def __init__(self, sim: Simulation) -> None:
        self.sim = sim
        sim.on("menu_change", self.change)

    def bootstrap(self) -> None:
        self._schedule_next()

    def _schedule_next(self) -> None:
        delay = self.sim.after_rate(self.sim.cfg.menu_changes_per_hour)
        if delay is not None:
            self.sim.schedule_in(delay, "menu_change")

    def change(self) -> None:
        sim, rng = self.sim, self.sim.rng
        self._schedule_next()
        restaurant_ids = [rid for rid, items in sim.world.menu.items() if items]
        if not restaurant_ids:
            return
        rid = rng.choice(restaurant_ids)
        items = sim.world.menu[rid]
        kind = rng.choices(["price", "availability", "add", "remove"], weights=[60, 25, 8, 7])[0]

        if kind == "price":
            item = rng.choice(list(items.values()))
            new_price = max(100, round(item.price_cents * rng.uniform(0.9, 1.15) / 10) * 10)
            if new_price == item.price_cents:
                new_price += 10
            sim.repo.update_menu_price(item.menu_item_id, new_price)
            item.price_cents = new_price
        elif kind == "availability":
            item = rng.choice(list(items.values()))
            available = sum(1 for m in items.values() if m.is_available)
            if item.is_available and available <= MIN_AVAILABLE:
                return
            sim.repo.set_menu_available(item.menu_item_id, not item.is_available)
            item.is_available = not item.is_available
        elif kind == "add":
            cuisine = sim.world.restaurants[rid].cuisine
            taken = {m.name for m in items.values()}
            options = [d for d in DISHES[cuisine] + DRINKS if d[0] not in taken]
            name, category, price = (
                rng.choice(options)
                if options
                else (f"Chef's Special No. {rng.randint(1, 99)}", "main", 1600)
            )
            item = MenuItem(0, rid, name, category, price, True)
            item.menu_item_id = sim.repo.insert_menu_item(item)
            items[item.menu_item_id] = item
        elif kind == "remove" and len(items) > MIN_MENU_SIZE:
            item = rng.choice(list(items.values()))
            if (
                item.is_available
                and sum(1 for m in items.values() if m.is_available) <= MIN_AVAILABLE
            ):
                return
            sim.repo.delete_menu_item(item.menu_item_id)
            del items[item.menu_item_id]
