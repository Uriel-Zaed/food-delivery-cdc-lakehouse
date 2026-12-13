"""Seed the reference data a delivery market needs before the first order.

Idempotent: if zones already exist the seed is skipped, so ``make seed`` is safe to repeat.
Deterministic: the same seed value gives the same restaurants, menus and people.
"""

from __future__ import annotations

import logging
import random
from dataclasses import dataclass

import psycopg
from faker import Faker

from simulator.catalog import CITY, DISHES, DRINKS, NAME_PATTERNS, VEHICLES, ZONES
from simulator.geo import jitter

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class SeedSize:
    restaurants_per_zone: int = 5
    couriers: int = 150
    customers: int = 2000


def seed(conn: psycopg.Connection, seed_value: int = 42, size: SeedSize | None = None) -> bool:
    """Load reference data. Returns False if the database was already seeded."""
    size = size or SeedSize()
    if conn.execute("SELECT count(*) FROM app.zones").fetchone() != (0,):
        log.info("database already seeded; skipping (run `make clean` to start over)")
        return False

    rng = random.Random(seed_value)
    fake = Faker("nl_NL")
    fake.seed_instance(seed_value)

    with conn.transaction(), conn.cursor() as cur:
        zone_ids: list[tuple[int, float, float]] = []
        for name, lat, lon in ZONES:
            cur.execute(
                "INSERT INTO app.zones (name, city, center_lat, center_lon) VALUES (%s, %s, %s, %s) "
                "RETURNING zone_id",
                (name, CITY, lat, lon),
            )
            zone_ids.append((cur.fetchone()[0], lat, lon))  # type: ignore[index]

        cuisines = list(DISHES)
        menu_rows = []
        for zone_id, zlat, zlon in zone_ids:
            for _ in range(size.restaurants_per_zone):
                cuisine = rng.choice(cuisines)
                name = rng.choice(NAME_PATTERNS[cuisine]).format(n=fake.last_name())
                lat, lon = jitter(rng, zlat, zlon, 0.01)
                cur.execute(
                    """INSERT INTO app.restaurants (name, cuisine, zone_id, lat, lon, rating)
                       VALUES (%s, %s, %s, %s, %s, %s) RETURNING restaurant_id""",
                    (name, cuisine, zone_id, lat, lon, round(rng.uniform(3.5, 4.9), 1)),
                )
                restaurant_id = cur.fetchone()[0]  # type: ignore[index]
                dishes = rng.sample(DISHES[cuisine], k=rng.randint(9, 10))
                dishes += rng.sample(DRINKS, k=rng.randint(2, 3))
                for dish, category, base_price in dishes:
                    price = round(base_price * rng.uniform(0.9, 1.2) / 10) * 10
                    menu_rows.append((restaurant_id, dish, category, price))
        cur.executemany(
            "INSERT INTO app.menu_items (restaurant_id, name, category, price_cents) VALUES (%s, %s, %s, %s)",
            menu_rows,
        )

        vehicles, weights = zip(*VEHICLES, strict=True)
        cur.executemany(
            "INSERT INTO app.couriers (full_name, vehicle_type, zone_id) VALUES (%s, %s, %s)",
            [
                (fake.name(), rng.choices(vehicles, weights=weights)[0], rng.choice(zone_ids)[0])
                for _ in range(size.couriers)
            ],
        )

        customers = []
        for i in range(size.customers):
            first, last = fake.first_name(), fake.last_name()
            email = f"{first}.{last}.{i}@example.com".lower().replace(" ", "")
            phone = f"+31 6 {rng.randint(10_000_000, 99_999_999)}"
            customers.append((f"{first} {last}", email, phone, rng.choice(zone_ids)[0]))
        cur.executemany(
            "INSERT INTO app.customers (full_name, email, phone, zone_id) VALUES (%s, %s, %s, %s)",
            customers,
        )

    log.info(
        "seeded %s zones, %s restaurants, %s menu items, %s couriers, %s customers",
        len(zone_ids),
        len(zone_ids) * size.restaurants_per_zone,
        len(menu_rows),
        size.couriers,
        size.customers,
    )
    return True
