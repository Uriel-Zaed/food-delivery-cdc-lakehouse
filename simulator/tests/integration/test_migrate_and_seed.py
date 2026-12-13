import pytest

from simulator.migrate import MigrationError, migrate
from simulator.seed import SeedSize, seed

pytestmark = pytest.mark.integration


def test_migrations_apply_once(conn):
    assert migrate(conn, target="001") == ["001_initial_schema"]
    assert migrate(conn) == ["002_orders_promo_code"]
    assert migrate(conn) == []
    assert conn.execute("SHOW wal_level").fetchone()[0] == "logical"


def test_editing_an_applied_migration_is_refused(conn):
    migrate(conn)
    conn.execute("UPDATE public.schema_migrations SET checksum = 'tampered'")
    with pytest.raises(MigrationError, match="changed after it was applied"):
        migrate(conn)


def test_seed_is_idempotent(conn):
    migrate(conn)
    size = SeedSize(restaurants_per_zone=2, couriers=10, customers=50)
    assert seed(conn, 1, size) is True
    assert seed(conn, 1, size) is False
    counts = conn.execute(
        """SELECT (SELECT count(*) FROM app.zones), (SELECT count(*) FROM app.restaurants),
                  (SELECT count(*) FROM app.couriers), (SELECT count(*) FROM app.customers)"""
    ).fetchone()
    assert counts == (8, 16, 10, 50)


def test_replica_identity_full_on_tables_with_deletes(conn):
    migrate(conn)
    rows = dict(
        conn.execute(
            """SELECT c.relname, c.relreplident FROM pg_class c
               JOIN pg_namespace n ON n.oid = c.relnamespace
               WHERE n.nspname = 'app' AND c.relkind = 'r'"""
        ).fetchall()
    )
    for table in ("customers", "menu_items", "orders", "order_items"):
        assert rows[table] == "f", table  # f = FULL
    assert rows["zones"] == "d"  # d = DEFAULT (primary key only)
