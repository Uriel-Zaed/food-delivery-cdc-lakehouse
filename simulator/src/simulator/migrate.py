"""A minimal forward-only migration runner.

The simulator plays the app, and the app owns its schema, so the app runs its migrations.

Rules, the same ones Flyway or Alembic enforce:
* Files are applied in name order (``001_...sql``, ``002_...sql``) and each one only once.
* Each file runs in its own transaction: it fully applies or not at all.
* An applied file must never change. Its checksum is stored, and a mismatch is an error,
  because editing history makes environments drift apart. Write a new migration instead.
* A Postgres advisory lock stops two runners from migrating at the same time.
"""

from __future__ import annotations

import hashlib
import logging
import os
from pathlib import Path

import psycopg

log = logging.getLogger(__name__)

LOCK_KEY = 0x5EED_DB  # any constant; identifies "the migration lock"


def default_migrations_dir() -> Path:
    env = os.environ.get("MIGRATIONS_DIR")
    if env:
        return Path(env)
    # simulator/src/simulator/migrate.py -> repo root
    return Path(__file__).resolve().parents[3] / "app_db" / "migrations"


class MigrationError(RuntimeError):
    pass


def migrate(
    conn: psycopg.Connection, migrations_dir: Path | None = None, target: str | None = None
) -> list[str]:
    """Apply pending migrations, up to and including ``target`` (e.g. "001") if given.

    Returns the versions applied in this call.
    """
    directory = migrations_dir or default_migrations_dir()
    files = sorted(directory.glob("*.sql"))
    if target is not None:
        files = [f for f in files if f.name.split("_", 1)[0] <= target]
    if not files:
        raise MigrationError(f"no migrations found in {directory}")

    conn.execute("SELECT pg_advisory_lock(%s)", (LOCK_KEY,))
    try:
        conn.execute(
            """CREATE TABLE IF NOT EXISTS public.schema_migrations (
                   version     text PRIMARY KEY,
                   checksum    text NOT NULL,
                   applied_at  timestamptz NOT NULL DEFAULT now())"""
        )
        applied = dict(
            conn.execute("SELECT version, checksum FROM public.schema_migrations").fetchall()
        )
        done: list[str] = []
        for path in files:
            body = path.read_text()
            checksum = hashlib.sha256(body.encode()).hexdigest()
            version = path.stem
            if version in applied:
                if applied[version] != checksum:
                    raise MigrationError(
                        f"migration {path.name} changed after it was applied; "
                        "never edit an applied migration, add a new one"
                    )
                continue
            with conn.transaction():
                conn.execute(body)  # type: ignore[arg-type]  # trusted file from the repo
                conn.execute(
                    "INSERT INTO public.schema_migrations (version, checksum) VALUES (%s, %s)",
                    (version, checksum),
                )
            log.info("applied migration %s", path.name)
            done.append(version)
        if not done:
            log.info("database is up to date (%s migrations applied)", len(applied))
        return done
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))
