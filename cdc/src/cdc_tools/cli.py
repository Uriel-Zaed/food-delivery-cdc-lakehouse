"""Command line: ``cdc register | status | pause | resume | restart | tail | verify | contracts ...``."""

from __future__ import annotations

import json
import re
from typing import Annotated

import typer

from cdc_tools.connect import ConnectClient
from cdc_tools.contracts import (
    Registry,
    apply_compatibility,
    check_registry,
    check_source,
    load_contracts,
    schema_variants,
)
from cdc_tools.events import EventReader
from cdc_tools.settings import CdcSettings
from cdc_tools.tail import run_tail
from cdc_tools.verify import verify_table, wait_caught_up
from simulator.config import DatabaseSettings
from simulator.postgres import connect

app = typer.Typer(add_completion=False, no_args_is_help=True, help=__doc__)
contracts_app = typer.Typer(no_args_is_help=True, help="Data contracts: check and enforce.")
app.add_typer(contracts_app, name="contracts")


def _settings() -> CdcSettings:
    return CdcSettings()


# --------------------------------------------------------------------------- connector
@app.command()
def register() -> None:
    """Create or update the Debezium connector from its JSON file, then wait for RUNNING."""
    client = ConnectClient(_settings())
    client.register()
    status = client.wait_running()
    typer.echo(
        f"connector {status['name']}: {status['connector']['state']}, "
        f"tasks: {[t['state'] for t in status['tasks']]}"
    )


@app.command()
def status() -> None:
    """Connector and task state."""
    s = ConnectClient(_settings()).status()
    typer.echo(json.dumps(s, indent=2) if s else "connector not registered")


@app.command()
def pause() -> None:
    """Pause the connector (the replication slot starts retaining WAL)."""
    ConnectClient(_settings()).pause()
    typer.echo("paused")


@app.command()
def resume() -> None:
    """Resume the connector: it continues from the last committed LSN."""
    ConnectClient(_settings()).resume()
    typer.echo("resumed")


@app.command()
def restart() -> None:
    """Restart the connector and its tasks."""
    client = ConnectClient(_settings())
    client.restart()
    client.wait_running()
    typer.echo("restarted and running")


# --------------------------------------------------------------------------- events
@app.command()
def tail(
    tables: Annotated[
        list[str] | None, typer.Argument(help="e.g. orders customers (default: all)")
    ] = None,
    from_beginning: Annotated[bool, typer.Option("--from-beginning")] = False,
    limit: Annotated[int | None, typer.Option(help="Stop after N events")] = None,
) -> None:
    """Print change events live, one line each, with only the fields that changed."""
    s = _settings()
    names = "|".join(re.escape(t) for t in tables) if tables else ".*"
    regex = f"^{re.escape(s.topic_prefix)}\\.app\\.({names})$"
    typer.echo(f"tailing {regex} (Ctrl-C to stop)")
    run_tail(EventReader(s), regex, from_beginning, limit)


@app.command()
def verify(
    table: Annotated[str | None, typer.Option(help="Only this dataset, e.g. orders")] = None,
) -> None:
    """Replay every topic and compare it with Postgres. Stop the simulator first."""
    s = _settings()
    contracts = [c for c in load_contracts(s.contracts_dir) if table in (None, c.dataset)]
    reader = EventReader(s)
    all_ok = True
    with connect(DatabaseSettings().database_url) as conn:
        waited = wait_caught_up(conn)
        typer.echo(f"replication slot caught up in {waited:.1f}s; replaying topics...\n")
        typer.echo(f"{'table':<24}{'events (c/u/d/r)':<26}{'db rows':>9}{'replayed':>10}  result")
        for c in contracts:
            r = verify_table(reader, conn, c)
            ev = r.events
            ops = f"{ev['c']}/{ev['u']}/{ev['d']}/{ev['r']}"
            result = (
                "OK"
                if r.ok
                else (
                    f"MISMATCH missing={len(r.missing_in_topic)} extra={len(r.extra_in_topic)} "
                    f"different={len(r.different)}"
                )
            )
            typer.echo(f"{r.table:<24}{ops:<26}{r.db_rows:>9}{r.topic_rows:>10}  {result}")
            for key, name, db_v, topic_v in r.different[:5]:
                typer.echo(f"    {key} {name}: db={db_v!r} topic={topic_v!r}")
            all_ok &= r.ok
    if not all_ok:
        raise typer.Exit(1)


# --------------------------------------------------------------------------- contracts
@contracts_app.command("check-source")
def contracts_check_source() -> None:
    """Producer-side check: does the Postgres schema still satisfy every contract?"""
    s = _settings()
    problems = []
    with connect(DatabaseSettings().database_url) as conn:
        for c in load_contracts(s.contracts_dir):
            problems += check_source(conn, c)
    _report(problems, "source schema satisfies all contracts")


@contracts_app.command("check-registry")
def contracts_check_registry() -> None:
    """Do the registered Avro schemas and compatibility modes match the contracts?"""
    s = _settings()
    reg = Registry(s.schema_registry_url)
    problems = []
    for c in load_contracts(s.contracts_dir):
        problems += check_registry(reg, c)
    _report(problems, "registered schemas satisfy all contracts")


@contracts_app.command("apply")
def contracts_apply() -> None:
    """Set each topic's Schema Registry compatibility mode from its contract."""
    s = _settings()
    reg = Registry(s.schema_registry_url)
    for c in load_contracts(s.contracts_dir):
        apply_compatibility(reg, c)
        typer.echo(f"{c.value_subject:<36} compatibility={c.compatibility}")


@contracts_app.command("whatif")
def contracts_whatif(dataset: str = "orders") -> None:
    """Ask the Schema Registry whether typical producer changes would be accepted."""
    s = _settings()
    reg = Registry(s.schema_registry_url)
    contract = next(c for c in load_contracts(s.contracts_dir) if c.dataset == dataset)
    latest = reg.latest(contract.value_subject)
    if latest is None:
        raise typer.BadParameter(f"no schema registered for {contract.value_subject} yet")
    level = reg.compatibility(contract.value_subject)
    typer.echo(f"{contract.value_subject} (version {latest['version']}, compatibility {level}):\n")
    for name, schema in schema_variants(json.loads(latest["schema"]), contract).items():
        ok, messages = reg.is_compatible(contract.value_subject, schema)
        typer.echo(f"  {'ACCEPTED' if ok else 'REJECTED':<9} {name}")
        for m in messages[:1]:
            typer.echo(f"            {str(m)[:150]}")


def _report(problems: list[str], ok_message: str) -> None:
    if problems:
        for p in problems:
            typer.echo(f"CONTRACT VIOLATION: {p}", err=True)
        raise typer.Exit(1)
    typer.echo(ok_message)


if __name__ == "__main__":
    app()
