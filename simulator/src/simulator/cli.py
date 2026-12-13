"""Command line: ``simulator migrate | seed | run``."""

from __future__ import annotations

import logging
import signal
import sys
from datetime import UTC, datetime
from typing import Annotated, Any

import typer

from simulator.clock import SimClock
from simulator.config import DatabaseSettings, SimConfig
from simulator.engine import Simulation
from simulator.migrate import migrate as run_migrations
from simulator.postgres import PostgresRepository, connect
from simulator.seed import seed as run_seed

app = typer.Typer(add_completion=False, no_args_is_help=True, help=__doc__)
log = logging.getLogger("simulator")


def _setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
        stream=sys.stdout,
    )


def _raise_keyboard_interrupt(signum: int, frame: object) -> None:
    raise KeyboardInterrupt


@app.command()
def migrate(
    target: Annotated[str | None, typer.Option(help="Stop after this version, e.g. 001")] = None,
) -> None:
    """Apply pending database migrations."""
    _setup_logging()
    with connect(DatabaseSettings().database_url) as conn:
        run_migrations(conn, target=target)


@app.command()
def seed(seed_value: Annotated[int, typer.Option("--seed")] = 42) -> None:
    """Load zones, restaurants, menus, couriers and customers (skipped if already seeded)."""
    _setup_logging()
    with connect(DatabaseSettings().database_url) as conn:
        run_seed(conn, seed_value)


@app.command()
def run(
    speed: Annotated[
        float | None, typer.Option(help="1 = real time, 60 = 1 sim-minute/s, 0 = max")
    ] = None,
    duration_minutes: Annotated[float | None, typer.Option(help="Simulated minutes to run")] = None,
    seed_value: Annotated[int | None, typer.Option("--seed")] = None,
    orders_per_minute_peak: Annotated[float | None, typer.Option()] = None,
    late_sync_pct: Annotated[float | None, typer.Option()] = None,
    poison_pct: Annotated[float | None, typer.Option()] = None,
    burst_multiplier: Annotated[float | None, typer.Option()] = None,
) -> None:
    """Run the simulator. Settings come from SIM_* env vars; flags override them."""
    _setup_logging()
    overrides: dict[str, Any] = {
        "speed": speed,
        "duration_minutes": duration_minutes,
        "seed": seed_value,
        "orders_per_minute_peak": orders_per_minute_peak,
        "late_sync_pct": late_sync_pct,
        "poison_pct": poison_pct,
        "burst_multiplier": burst_multiplier,
    }
    cfg = SimConfig(**{k: v for k, v in overrides.items() if v is not None})

    # `docker compose stop` sends SIGTERM: turn it into a clean shutdown (the open
    # transaction rolls back, the connection closes).
    signal.signal(signal.SIGTERM, _raise_keyboard_interrupt)

    with connect(DatabaseSettings().database_url) as conn:
        repo = PostgresRepository(conn)
        start = datetime.now(UTC)
        # Never let simulated time go backwards: a fast run (speed > 1) leaves event times in
        # the future, and a restart must continue after them.
        latest = repo.latest_event_time()
        if latest is not None and latest > start:
            log.warning(
                "data from a faster run reaches %s, so the clock starts there (%s ahead of the "
                "wall clock). Run `make clean seed` for a live demo where event time = now.",
                latest.isoformat(timespec="seconds"),
                str(latest - start).split(".")[0],
            )
            start = latest
        sim = Simulation(cfg, repo, SimClock(start, cfg.speed))
        if not sim.world.zones:
            log.error("no reference data: run `make seed` first")
            raise typer.Exit(1)
        try:
            summary = sim.run()
        except KeyboardInterrupt:
            log.info("stopped")
            return
    ops = summary.op_counts
    log.info("events by kind: %s", dict(summary.event_counts.most_common()))
    log.info("row changes: %s", dict(sorted(ops.items())))
    if summary.errors:
        raise typer.Exit(1)


if __name__ == "__main__":
    app()
