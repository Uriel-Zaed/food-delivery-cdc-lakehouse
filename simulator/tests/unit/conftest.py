from __future__ import annotations

from datetime import UTC, datetime

import pytest

from simulator.models import Courier, MenuItem, Restaurant, World, Zone

# 10:00 UTC = 11:00 in Amsterdam: the lunch rush is about to start.
START = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)


def build_world() -> World:
    w = World()
    for zid, (lat, lon) in enumerate([(52.37, 4.89), (52.35, 4.89), (52.36, 4.93)], start=1):
        w.zones[zid] = Zone(zid, f"zone-{zid}", lat, lon)
    item_id = 0
    for rid in range(1, 7):
        zone = w.zones[(rid % 3) + 1]
        w.restaurants[rid] = Restaurant(rid, zone.zone_id, "pizza", zone.lat, zone.lon, 4.2, True)
        w.menu[rid] = {}
        for n in range(10):
            item_id += 1
            w.menu[rid][item_id] = MenuItem(item_id, rid, f"dish-{n}", "main", 1000 + n * 50, True)
    for cid in range(1, 16):
        zone = w.zones[(cid % 3) + 1]
        w.couriers[cid] = Courier(cid, zone.zone_id, "offline", zone.lat, zone.lon)
    for cust in range(1, 201):
        w.customers[cust] = (cust % 3) + 1
    return w


@pytest.fixture
def world() -> World:
    return build_world()
