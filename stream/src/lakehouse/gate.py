"""The contract gate: typed rows from JSON, and the contract's checks as Spark SQL.

The data contract (``contracts/<dataset>.yaml``) is the single source of truth for three things
the stream needs:

* the **silver schema**: one column per contracted field, with the contract's type. Columns the
  source has but the contract doesn't promise (``orders.created_at``) never reach silver;
* the **checks**: required fields, ``allowed`` values, and ``rules``. Rules are already SQL
  boolean expressions (``tip_cents <= 10 * greatest(subtotal_cents, 100)``), so Spark evaluates
  them as they are written in the YAML;
* the **primary key** for MERGE.

A check fails only when its expression is FALSE. NULL means "unknown" and passes, like a SQL
CHECK constraint; nullability is the job of the ``required`` check.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import Column

    from cdc_tools.contracts import Contract

SPARK_TYPES = {
    "long": "BIGINT",
    "int": "INT",
    "string": "STRING",
    "boolean": "BOOLEAN",
    "double": "DOUBLE",
    "timestamp": "TIMESTAMP",
}


def _quote(name: str) -> str:
    return f"`{name}`"


def json_ddl(contract: Contract) -> str:
    """Schema to parse a before/after JSON image. Timestamps are read as text and cast after:
    Debezium sends them as ISO-8601 strings (io.debezium.time.ZonedTimestamp)."""
    return ", ".join(
        f"{_quote(f.name)} {'STRING' if f.type == 'timestamp' else SPARK_TYPES[f.type]}"
        for f in contract.fields
    )


def column_ddl(contract: Contract) -> str:
    """Silver columns for the contracted fields (NOT NULL is left to the gate, not the table)."""
    return ", ".join(f"{_quote(f.name)} {SPARK_TYPES[f.type]}" for f in contract.fields)


def parse_image(json_col: str, contract: Contract) -> list[Column]:
    """One typed column per contracted field, parsed from a before/after JSON image."""
    from pyspark.sql import functions as F

    parsed = F.from_json(F.col(json_col), json_ddl(contract))
    cols = []
    for f in contract.fields:
        c = parsed[f.name]
        if f.type == "timestamp":
            c = c.cast("timestamp")
        cols.append(c.alias(f.name))
    return cols


def contract_checks(contract: Contract) -> list[tuple[str, str]]:
    """(check name, SQL expression that is TRUE for a valid row), in a stable order."""
    checks: list[tuple[str, str]] = []
    for f in contract.fields:
        if f.required:
            checks.append((f"required:{f.name}", f"{_quote(f.name)} IS NOT NULL"))
    for f in contract.fields:
        if f.allowed:
            values = ", ".join("'" + v.replace("'", "''") + "'" for v in f.allowed)
            checks.append((f"allowed:{f.name}", f"{_quote(f.name)} IN ({values})"))
    for r in contract.rules:
        checks.append((f"rule:{r.name}", " ".join(r.expression.split())))
    return checks


def violations(contract: Contract) -> Column:
    """array<string> of the checks this row fails (empty = valid)."""
    from pyspark.sql import functions as F

    failed = [F.when(~F.expr(expr), F.lit(name)) for name, expr in contract_checks(contract)]
    if not failed:
        return F.array().cast("array<string>")
    return F.filter(F.array(*failed), lambda x: x.isNotNull())
