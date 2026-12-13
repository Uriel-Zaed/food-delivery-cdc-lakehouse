"""Shared integration fixtures: a throwaway database next to the dev one.

Tests never touch the `delivery` database you demo with. They create `delivery_test`
from scratch, so every run starts from the same empty state.
"""

from __future__ import annotations

import os
from collections.abc import Iterator

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from simulator.migrate import migrate
from simulator.postgres import connect
from simulator.seed import SeedSize, seed

ADMIN_URL = os.environ.get("DATABASE_URL", "postgresql://delivery:delivery@localhost:5432/delivery")
TEST_DB = "delivery_test"


def _test_url() -> str:
    params = conninfo_to_dict(ADMIN_URL)
    params["dbname"] = TEST_DB
    return make_conninfo(**params)


@pytest.fixture
def db_url() -> Iterator[str]:
    with psycopg.connect(ADMIN_URL, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
        admin.execute(f"CREATE DATABASE {TEST_DB}")
    yield _test_url()


@pytest.fixture
def conn(db_url: str) -> Iterator[psycopg.Connection]:
    with connect(db_url) as c:
        yield c


@pytest.fixture
def seeded(conn: psycopg.Connection) -> psycopg.Connection:
    migrate(conn)
    seed(conn, 42, SeedSize(restaurants_per_zone=3, couriers=60, customers=300))
    return conn
