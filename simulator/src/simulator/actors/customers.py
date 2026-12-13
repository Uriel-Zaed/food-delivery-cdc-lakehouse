"""Customers: sign-ups, moving to another zone, and account deletion (GDPR).

A deletion is a real ``DELETE``. Their past orders stay, with ``customer_id`` set to NULL
by the foreign key (``ON DELETE SET NULL``), because orders are financial records. Downstream
the lakehouse must apply the same deletion: Phase 3 tests exactly that.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from simulator.engine import Simulation


class CustomerActor:
    def __init__(self, sim: Simulation) -> None:
        self.sim = sim
        # A list for O(1) random choice; dict lookups use sim.world.customers.
        self.ids: list[int] = list(sim.world.customers)
        sim.on("customer_signup", self.signup)
        sim.on("customer_move", self.move)
        sim.on("customer_delete", self.delete)

    def bootstrap(self) -> None:
        cfg = self.sim.cfg
        self._schedule("customer_signup", cfg.customer_signups_per_hour)
        self._schedule("customer_move", cfg.customer_moves_per_hour)
        self._schedule("customer_delete", cfg.customer_deletions_per_hour)

    def _schedule(self, kind: str, per_hour: float) -> None:
        delay = self.sim.after_rate(per_hour)
        if delay is not None:
            self.sim.schedule_in(delay, kind)

    def random_customer(self) -> tuple[int, int] | None:
        if not self.ids:
            return None
        customer_id = self.sim.rng.choice(self.ids)
        return customer_id, self.sim.world.customers[customer_id]

    def signup(self) -> None:
        sim, rng = self.sim, self.sim.rng
        self._schedule("customer_signup", sim.cfg.customer_signups_per_hour)
        first, last = sim.faker.first_name(), sim.faker.last_name()
        email = f"{first}.{last}.{rng.getrandbits(40):x}@example.com".lower().replace(" ", "")
        zone_id = rng.choice(list(sim.world.zones))
        phone = f"+31 6 {rng.randint(10_000_000, 99_999_999)}"
        customer_id = sim.repo.insert_customer(f"{first} {last}", email, phone, zone_id)
        sim.world.customers[customer_id] = zone_id
        self.ids.append(customer_id)

    def move(self) -> None:
        sim, rng = self.sim, self.sim.rng
        self._schedule("customer_move", sim.cfg.customer_moves_per_hour)
        picked = self.random_customer()
        if picked is None or len(sim.world.zones) < 2:
            return
        customer_id, zone_id = picked
        new_zone = rng.choice([z for z in sim.world.zones if z != zone_id])
        sim.repo.update_customer_zone(customer_id, new_zone)
        sim.world.customers[customer_id] = new_zone

    def delete(self) -> None:
        sim = self.sim
        self._schedule("customer_delete", sim.cfg.customer_deletions_per_hour)
        # Only customers with nothing in flight; a few tries is plenty.
        for _ in range(5):
            picked = self.random_customer()
            if picked is None:
                return
            customer_id = picked[0]
            if sim.orders.active_by_customer.get(customer_id, 0) == 0:
                break
        else:
            return
        sim.repo.delete_customer(customer_id)
        del sim.world.customers[customer_id]
        idx = self.ids.index(customer_id)
        self.ids[idx] = self.ids[-1]
        self.ids.pop()
