"""Postgres implementation of the Repository.

The connection runs in autocommit mode, and ``transaction()`` opens a real BEGIN/COMMIT block.
Each simulator event runs inside one, so an event's writes are atomic. Downstream, Debezium
sees them as one transaction too.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from simulator.models import (
    ActiveOrder,
    Courier,
    MenuItem,
    NewOrder,
    OrderLine,
    Restaurant,
    World,
    Zone,
)
from simulator.state_machine import (
    STATUS_TIMESTAMP_COLUMN,
    CancelReason,
    OrderStatus,
    check_transition,
)


def connect(database_url: str) -> psycopg.Connection:
    return psycopg.connect(database_url, autocommit=True, application_name="delivery-simulator")


class PostgresRepository:
    def __init__(self, conn: psycopg.Connection) -> None:
        self.conn = conn
        self.op_counts: Counter[str] = Counter()

    @contextmanager
    def transaction(self) -> Iterator[None]:
        with self.conn.transaction():
            yield

    def _exec(self, op: str, query: str | sql.Composed, params: dict | tuple = ()) -> int:
        cur = self.conn.execute(query, params)
        self.op_counts[op] += max(cur.rowcount, 0)
        return cur.rowcount

    # -- loading ----------------------------------------------------------------
    def load_world(self) -> World:
        w = World()
        with self.conn.cursor(row_factory=dict_row) as cur:
            w.order_columns = {
                r["column_name"]
                for r in cur.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = 'app' AND table_name = 'orders'"
                )
            }
            for r in cur.execute("SELECT zone_id, name, center_lat, center_lon FROM app.zones"):
                w.zones[r["zone_id"]] = Zone(
                    r["zone_id"], r["name"], r["center_lat"], r["center_lon"]
                )
            for r in cur.execute(
                "SELECT restaurant_id, zone_id, cuisine, lat, lon, rating, is_open "
                "FROM app.restaurants ORDER BY restaurant_id"
            ):
                w.restaurants[r["restaurant_id"]] = Restaurant(
                    r["restaurant_id"],
                    r["zone_id"],
                    r["cuisine"],
                    r["lat"],
                    r["lon"],
                    float(r["rating"]),
                    r["is_open"],
                )
                w.menu[r["restaurant_id"]] = {}
            for r in cur.execute(
                "SELECT menu_item_id, restaurant_id, name, category, price_cents, is_available "
                "FROM app.menu_items ORDER BY menu_item_id"
            ):
                w.menu[r["restaurant_id"]][r["menu_item_id"]] = MenuItem(**r)
            for r in cur.execute(
                """SELECT c.courier_id, c.zone_id, c.status,
                          coalesce(l.lat, z.center_lat) AS lat, coalesce(l.lon, z.center_lon) AS lon
                   FROM app.couriers c
                   JOIN app.zones z USING (zone_id)
                   LEFT JOIN app.courier_locations l USING (courier_id)
                   ORDER BY c.courier_id"""
            ):
                w.couriers[r["courier_id"]] = Courier(**r)
            for r in cur.execute(
                "SELECT customer_id, zone_id FROM app.customers ORDER BY customer_id"
            ):
                w.customers[r["customer_id"]] = r["zone_id"]
            for r in cur.execute(
                """SELECT order_id, status, customer_id, restaurant_id, courier_id, subtotal_cents,
                          delivery_lat, delivery_lon, accepted_at
                   FROM app.orders
                   WHERE status IN ('placed', 'accepted', 'picked_up')
                   ORDER BY order_id"""
            ):
                r["status"] = OrderStatus(r["status"])
                w.active_orders[r["order_id"]] = ActiveOrder(**r)
            for r in cur.execute(
                """SELECT i.order_id, i.order_item_id, i.menu_item_id, i.item_name, i.quantity,
                          i.unit_price_cents
                   FROM app.order_items i JOIN app.orders o USING (order_id)
                   WHERE o.status = 'placed'
                   ORDER BY i.order_item_id"""
            ):
                order_id = r.pop("order_id")
                w.active_orders[order_id].lines.append(OrderLine(**r))
        return w

    def latest_event_time(self) -> datetime | None:
        """Newest business timestamp written so far (simulated time can run ahead of the wall clock)."""
        row = self.conn.execute(
            """SELECT max(greatest(placed_at, accepted_at, picked_up_at, delivered_at, cancelled_at))
               FROM app.orders"""
        ).fetchone()
        return row[0] if row else None

    # -- orders -----------------------------------------------------------------
    def insert_order(self, order: NewOrder) -> tuple[int, list[int]]:
        columns = [
            "customer_id",
            "restaurant_id",
            "subtotal_cents",
            "delivery_fee_cents",
            "tip_cents",
            "delivery_lat",
            "delivery_lon",
            "placed_at",
        ]
        values = [
            order.customer_id,
            order.restaurant_id,
            order.subtotal_cents,
            order.delivery_fee_cents,
            order.tip_cents,
            order.delivery_lat,
            order.delivery_lon,
            order.placed_at,
        ]
        if order.promo_code is not None:
            columns.append("promo_code")
            values.append(order.promo_code)
        query = sql.SQL("INSERT INTO app.orders ({}) VALUES ({}) RETURNING order_id").format(
            sql.SQL(", ").join(map(sql.Identifier, columns)),
            sql.SQL(", ").join(sql.Placeholder() * len(values)),
        )
        row = self.conn.execute(query, values).fetchone()
        assert row is not None
        order_id = row[0]
        self.op_counts["orders.insert"] += 1
        item_ids = [self.insert_order_item(order_id, line) for line in order.lines]
        return order_id, item_ids

    def insert_order_item(self, order_id: int, line: OrderLine) -> int:
        row = self.conn.execute(
            """INSERT INTO app.order_items (order_id, menu_item_id, item_name, quantity, unit_price_cents)
               VALUES (%s, %s, %s, %s, %s) RETURNING order_item_id""",
            (order_id, line.menu_item_id, line.item_name, line.quantity, line.unit_price_cents),
        ).fetchone()
        assert row is not None
        self.op_counts["order_items.insert"] += 1
        return row[0]

    def update_order_subtotal(self, order_id: int, subtotal_cents: int) -> bool:
        return (
            self._exec(
                "orders.update",
                "UPDATE app.orders SET subtotal_cents = %s WHERE order_id = %s AND status = 'placed'",
                (subtotal_cents, order_id),
            )
            == 1
        )

    def delete_order_item(self, order_item_id: int) -> None:
        self._exec(
            "order_items.delete",
            "DELETE FROM app.order_items WHERE order_item_id = %s",
            (order_item_id,),
        )

    def transition_order(
        self,
        order_id: int,
        expected: OrderStatus,
        target: OrderStatus,
        at: datetime,
        cancel_reason: CancelReason | None = None,
        tip_cents: int | None = None,
    ) -> bool:
        check_transition(expected, target)
        sets = [
            sql.SQL("status = %(target)s"),
            sql.SQL("{} = %(at)s").format(sql.Identifier(STATUS_TIMESTAMP_COLUMN[target])),
        ]
        if cancel_reason is not None:
            sets.append(sql.SQL("cancel_reason = %(reason)s"))
        if tip_cents is not None:
            sets.append(sql.SQL("tip_cents = %(tip)s"))
        query = sql.SQL(
            "UPDATE app.orders SET {} WHERE order_id = %(id)s AND status = %(expected)s"
        ).format(sql.SQL(", ").join(sets))
        params = {
            "target": target.value,
            "at": at,
            "id": order_id,
            "expected": expected.value,
            "reason": cancel_reason.value if cancel_reason else None,
            "tip": tip_cents,
        }
        return self._exec("orders.update", query, params) == 1

    def assign_courier(self, order_id: int, courier_id: int) -> bool:
        return (
            self._exec(
                "orders.update",
                """UPDATE app.orders SET courier_id = %s
               WHERE order_id = %s AND status = 'accepted' AND courier_id IS NULL""",
                (courier_id, order_id),
            )
            == 1
        )

    # -- couriers ---------------------------------------------------------------
    def set_courier_status(self, courier_id: int, status: str) -> None:
        self._exec(
            "couriers.update",
            "UPDATE app.couriers SET status = %s WHERE courier_id = %s",
            (status, courier_id),
        )

    def upsert_courier_location(
        self, courier_id: int, lat: float, lon: float, at: datetime
    ) -> None:
        self._exec(
            "courier_locations.upsert",
            """INSERT INTO app.courier_locations (courier_id, lat, lon, recorded_at)
               VALUES (%s, %s, %s, %s)
               ON CONFLICT (courier_id) DO UPDATE
               SET lat = EXCLUDED.lat, lon = EXCLUDED.lon, recorded_at = EXCLUDED.recorded_at""",
            (courier_id, lat, lon, at),
        )

    # -- menus ------------------------------------------------------------------
    def update_menu_price(self, menu_item_id: int, price_cents: int) -> None:
        self._exec(
            "menu_items.update",
            "UPDATE app.menu_items SET price_cents = %s WHERE menu_item_id = %s",
            (price_cents, menu_item_id),
        )

    def set_menu_available(self, menu_item_id: int, is_available: bool) -> None:
        self._exec(
            "menu_items.update",
            "UPDATE app.menu_items SET is_available = %s WHERE menu_item_id = %s",
            (is_available, menu_item_id),
        )

    def insert_menu_item(self, item: MenuItem) -> int:
        row = self.conn.execute(
            """INSERT INTO app.menu_items (restaurant_id, name, category, price_cents, is_available)
               VALUES (%s, %s, %s, %s, %s) RETURNING menu_item_id""",
            (item.restaurant_id, item.name, item.category, item.price_cents, item.is_available),
        ).fetchone()
        assert row is not None
        self.op_counts["menu_items.insert"] += 1
        return row[0]

    def delete_menu_item(self, menu_item_id: int) -> None:
        self._exec(
            "menu_items.delete",
            "DELETE FROM app.menu_items WHERE menu_item_id = %s",
            (menu_item_id,),
        )

    # -- customers --------------------------------------------------------------
    def insert_customer(self, full_name: str, email: str, phone: str, zone_id: int) -> int:
        row = self.conn.execute(
            """INSERT INTO app.customers (full_name, email, phone, zone_id)
               VALUES (%s, %s, %s, %s) RETURNING customer_id""",
            (full_name, email, phone, zone_id),
        ).fetchone()
        assert row is not None
        self.op_counts["customers.insert"] += 1
        return row[0]

    def update_customer_zone(self, customer_id: int, zone_id: int) -> None:
        self._exec(
            "customers.update",
            "UPDATE app.customers SET zone_id = %s WHERE customer_id = %s",
            (zone_id, customer_id),
        )

    def delete_customer(self, customer_id: int) -> None:
        self._exec(
            "customers.delete", "DELETE FROM app.customers WHERE customer_id = %s", (customer_id,)
        )

    # -- restaurants ------------------------------------------------------------
    def set_restaurant_open(self, restaurant_id: int, is_open: bool) -> None:
        self._exec(
            "restaurants.update",
            "UPDATE app.restaurants SET is_open = %s WHERE restaurant_id = %s",
            (is_open, restaurant_id),
        )

    def set_restaurant_rating(self, restaurant_id: int, rating: float) -> None:
        self._exec(
            "restaurants.update",
            "UPDATE app.restaurants SET rating = %s WHERE restaurant_id = %s",
            (rating, restaurant_id),
        )
