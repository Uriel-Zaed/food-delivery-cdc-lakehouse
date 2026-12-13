"""Command line: ``lake run | verify | maintain | time-travel | sql``.

``run``, ``maintain``, ``time-travel`` and ``sql`` start Spark (in the Spark image).
``verify`` uses PyIceberg and runs anywhere Python runs (the tools image, the host, CI).
"""

from __future__ import annotations

import json
import logging
from typing import Annotated

import typer

from cdc_tools.contracts import load_contracts
from cdc_tools.settings import CdcSettings
from lakehouse.settings import LakeSettings

app = typer.Typer(add_completion=False, no_args_is_help=True, help=__doc__)


def _contracts():
    return load_contracts(CdcSettings().contracts_dir)


def _logging() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    for noisy in ("py4j", "httpx"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


@app.command()
def run() -> None:
    """Run the streaming app (all queries) until stopped."""
    _logging()
    from lakehouse.app import run as run_app

    run_app()


@app.command()
def maintain(
    only: Annotated[str | None, typer.Option(help="Only tables whose name contains this")] = None,
    expire_minutes: Annotated[int, typer.Option(help="Expire snapshots older than this")] = 60,
    retain_last: Annotated[int, typer.Option(help="Always keep this many snapshots")] = 20,
) -> None:
    """Compact data files, rewrite delete files, expire snapshots; print before/after."""
    from lakehouse.maintenance import maintain as do_maintain
    from lakehouse.spark import build_session

    spark = build_session(LakeSettings(), "fd-lake-maintenance")
    results = do_maintain(spark, _contracts(), expire_minutes, retain_last, only)
    typer.echo(
        f"{'table':<30}{'data files':>16}{'delete files':>16}{'snapshots':>14}{'avg file kB':>16}"
    )
    tot = {"b": [0, 0, 0], "a": [0, 0, 0]}
    for table, b, a in results:

        def avg(s):
            return s["data_bytes"] / s["data_files"] / 1024 if s["data_files"] else 0

        typer.echo(
            f"{table.removeprefix('lake.'):<30}"
            f"{b['data_files']:>7} -> {a['data_files']:<6}"
            f"{b['delete_files']:>7} -> {a['delete_files']:<6}"
            f"{b['snapshots']:>5} -> {a['snapshots']:<6}"
            f"{avg(b):>7.0f} -> {avg(a):<6.0f}"
        )
        for k, s in (("b", b), ("a", a)):
            tot[k][0] += s["data_files"]
            tot[k][1] += s["delete_files"]
            tot[k][2] += s["snapshots"]
    typer.echo(
        f"{'TOTAL':<30}{tot['b'][0]:>7} -> {tot['a'][0]:<6}{tot['b'][1]:>7} -> {tot['a'][1]:<6}"
        f"{tot['b'][2]:>5} -> {tot['a'][2]:<6}"
    )


@app.command("time-travel")
def time_travel_cmd(
    table: Annotated[str, typer.Option(help="Dataset, e.g. orders, customers")] = "orders",
    key: Annotated[int | None, typer.Option(help="Primary key (default: latest delete)")] = None,
) -> None:
    """Show a deleted row as it was just before its delete (Iceberg time travel)."""
    from lakehouse.maintenance import time_travel
    from lakehouse.spark import build_session

    contract = next(c for c in _contracts() if c.dataset == table)
    spark = build_session(LakeSettings(), "fd-lake-time-travel")
    r = time_travel(spark, contract, key)
    if not r["found"]:
        typer.echo(f"no delete of {table} recorded in lake.silver.cdc_deletes yet")
        raise typer.Exit(1)
    pk = contract.primary_key[0]
    typer.echo(f"{table} {pk}={r['key']}")
    typer.echo(f"  now:                      {len(r['now'])} row(s) in lake.silver.{table}")
    typer.echo(f"  TIMESTAMP AS OF {r['as_of']}:")
    for row in r["before_delete"]:
        shown = {k: v for k, v in row.items() if v is not None and not k.startswith("_")}
        typer.echo(f"    {json.dumps(shown, default=str)}")
    typer.echo("  history in bronze (op, lsn, status, ingested_at):")
    for h in r["history"]:
        typer.echo(f"    {h['op']}  {h['lsn']}  {h['status']}  {h['ingested_at']}")


@app.command()
def sql(query: str, limit: int = 50) -> None:
    """Run a Spark SQL query against the lake and print the result."""
    from lakehouse.spark import build_session

    spark = build_session(LakeSettings(), "fd-lake-sql")
    spark.sql(query).show(limit, truncate=False)


@app.command()
def verify(
    timeout: Annotated[int, typer.Option(help="Seconds to wait for the stream to catch up")] = 600,
    quiet: Annotated[int, typer.Option(help="Seconds without silver commits = caught up")] = 0,
) -> None:
    """Kafka offsets vs bronze (no duplicates, no gaps) and silver vs Postgres, every table."""
    from cdc_tools.verify import wait_caught_up
    from lakehouse.verify import (
        Lake,
        check_offsets,
        compare_rows,
        wait_until_ingested,
        wait_until_quiet,
    )
    from simulator.config import DatabaseSettings
    from simulator.postgres import connect

    s, cdc = LakeSettings(), CdcSettings()
    contracts = _contracts()
    lake = Lake(s.pyiceberg_properties)
    ok = True
    with connect(DatabaseSettings().database_url) as conn:
        waited = wait_caught_up(conn)
        typer.echo(f"replication slot caught up in {waited:.1f}s; waiting for Spark...")
        marks = wait_until_ingested(lake, contracts, cdc.bootstrap_servers, timeout)
        wait_until_quiet(
            lake,
            [f"silver.{c.dataset}" for c in contracts],
            quiet or s.trigger_seconds + 15,
            timeout,
        )

        typer.echo("\n1. Kafka offsets vs the lake (bronze + undecodable messages in quarantine)")
        typer.echo(
            f"{'topic':<26}{'kafka offsets':>15}{'lake rows':>11}{'duplicates':>12}{'gaps':>7}  result"
        )
        for c in contracts:
            checks = check_offsets(lake.lake_offsets(c), marks[c.topic])
            expected = sum(ch.high - ch.low for ch in checks)
            rows = sum(ch.rows for ch in checks)
            dup = sum(ch.duplicates for ch in checks)
            gaps = sum(len(ch.missing) for ch in checks)
            good = all(ch.ok for ch in checks)
            ok &= good
            typer.echo(
                f"{c.topic:<26}{expected:>15}{rows:>11}{dup:>12}{gaps:>7}  {'OK' if good else 'FAIL'}"
            )
            for ch in checks:
                if ch.missing:
                    typer.echo(f"    partition {ch.partition} missing offsets {ch.missing[:5]}")

        typer.echo("\n2. silver vs Postgres (every contracted field, deletes included)")
        typer.echo(
            f"{'table':<20}{'db rows':>9}{'silver':>9}{'missing':>9}{'extra':>7}{'differ':>8}{'quarantined':>13}  result"
        )
        for c in contracts:
            schema, table = c.table.split(".", 1)
            names = [f.name for f in c.fields]
            db = {}
            for row in conn.execute(f"SELECT {', '.join(names)} FROM {schema}.{table}"):
                rec = dict(zip(names, row, strict=True))
                db[tuple(rec[k] for k in c.primary_key)] = rec
            r = compare_rows(c, db, lake.silver_state(c), lake.quarantined_keys(c))
            ok &= r.ok
            typer.echo(
                f"{c.dataset:<20}{r.db_rows:>9}{r.silver_rows:>9}{len(r.missing):>9}{len(r.extra):>7}"
                f"{len(r.different):>8}{len(r.quarantined):>13}  {'OK' if r.ok else 'MISMATCH'}"
            )
            for key, name, a, b in r.different[:5]:
                typer.echo(f"    {key} {name}: postgres={a!r} silver={b!r}")

    q = lake.quarantine_summary()
    if q:
        typer.echo("\n3. quarantine (bronze.quarantine, also sent to dlq.<table>)")
        for (t, stage, reason), n in sorted(q.items()):
            typer.echo(f"    {t:<18}{stage:<10}{reason:<40}{n:>6}")
    dropped: dict[str, int] = {}
    for r in lake.rows("rt.stream_progress", ("query_name", "rows_dropped_by_watermark")):
        dropped[r["query_name"]] = dropped.get(r["query_name"], 0) + (
            r["rows_dropped_by_watermark"] or 0
        )
    if dropped:
        typer.echo("\n4. late events dropped by the watermark (counted, from rt.stream_progress)")
        for name, n in sorted(dropped.items()):
            typer.echo(f"    {name:<14}{n:>6}")
    if not ok:
        raise typer.Exit(1)
    typer.echo("\nlake verified: every offset exactly once, silver matches Postgres")


if __name__ == "__main__":
    app()
