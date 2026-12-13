"""Producer-side contract checks against a real Postgres schema (what CI runs on every migration)."""

from pathlib import Path

import pytest

from cdc_tools.contracts import check_source, load_contracts
from simulator.migrate import migrate

pytestmark = pytest.mark.integration

CONTRACTS = load_contracts(Path(__file__).resolve().parents[2] / "contracts")


def violations(conn):
    return [p for c in CONTRACTS for p in check_source(conn, c)]


def test_current_migrations_satisfy_every_contract(conn):
    migrate(conn)
    assert violations(conn) == []


def test_contract_catches_breaking_migrations(conn):
    migrate(conn)
    conn.execute("ALTER TABLE app.orders ALTER COLUMN tip_cents TYPE bigint")
    conn.execute("ALTER TABLE app.customers DROP COLUMN phone")
    conn.execute("ALTER TABLE app.menu_items ALTER COLUMN price_cents DROP NOT NULL")
    found = violations(conn)
    assert any("orders.tip_cents: type bigint" in p for p in found)
    assert any("customers.phone: contracted column is missing" in p for p in found)
    assert any("menu_items.price_cents: contract says required" in p for p in found)


def test_additive_change_is_fine(conn):
    migrate(conn)
    conn.execute("ALTER TABLE app.orders ADD COLUMN loyalty_tier text")
    assert violations(conn) == []


def test_old_schema_lacks_the_newer_contract_field(conn):
    """At migration 001 the orders contract (v2) is not yet satisfied: promo_code comes in 002."""
    migrate(conn, target="001")
    assert violations(conn) == ["app.orders.promo_code: contracted column is missing"]
