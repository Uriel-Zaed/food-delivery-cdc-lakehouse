"""Data contracts: the promise a producer makes about a dataset, as reviewable YAML in git.

A contract (``contracts/<dataset>.yaml``) states owner, primary key, fields with types and
nullability, allowed values, semantic rules, PII, freshness SLA and the schema-compatibility
mode. It is enforced in three places:

1. **Producer CI** (``check_source``): the Postgres table must still provide every contracted
   field with the same type and nullability. A migration that drops, renames or retypes a
   contracted column fails the build before it ships.
2. **Schema Registry** (``apply_compatibility``): each topic's subject gets the contract's
   compatibility mode, so an incompatible schema is rejected at write time and the connector
   stops instead of publishing data consumers can't read.
3. **Consumers** (Phase 3): ``rules`` are checked in the stream; violating rows go to a DLQ.

The source may have MORE columns than the contract: consumers may only rely on what is contracted.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any, Literal

import httpx
import psycopg
import yaml
from pydantic import BaseModel, Field, model_validator

LogicalType = Literal["long", "int", "string", "boolean", "double", "timestamp"]
Compatibility = Literal[
    "BACKWARD",
    "BACKWARD_TRANSITIVE",
    "FORWARD",
    "FORWARD_TRANSITIVE",
    "FULL",
    "FULL_TRANSITIVE",
    "NONE",
]

# Postgres type -> contract type (numeric becomes double: decimal.handling.mode=double).
PG_TYPES: dict[str, LogicalType] = {
    "bigint": "long",
    "integer": "int",
    "smallint": "int",
    "text": "string",
    "character varying": "string",
    "boolean": "boolean",
    "double precision": "double",
    "numeric": "double",
    "timestamp with time zone": "timestamp",
}


class ContractField(BaseModel):
    name: str
    type: LogicalType
    required: bool = False
    description: str = ""
    allowed: list[str] | None = None
    pii: bool = False


class ContractRule(BaseModel):
    name: str
    expression: str  # a SQL boolean expression over one row; true = valid
    description: str = ""


class Contract(BaseModel):
    dataset: str
    version: int
    owner: str
    description: str
    table: str
    topic: str
    primary_key: list[str]
    compatibility: Compatibility = "FULL_TRANSITIVE"
    freshness_minutes: int = Field(gt=0)
    fields: list[ContractField]
    rules: list[ContractRule] = []

    @model_validator(mode="after")
    def _consistent(self) -> Contract:
        names = [f.name for f in self.fields]
        if len(names) != len(set(names)):
            raise ValueError(f"{self.dataset}: duplicate field names")
        by_name = {f.name: f for f in self.fields}
        for k in self.primary_key:
            if k not in by_name or not by_name[k].required:
                raise ValueError(f"{self.dataset}: primary key {k} must be a required field")
        return self

    @property
    def value_subject(self) -> str:
        return f"{self.topic}-value"

    @property
    def key_subject(self) -> str:
        return f"{self.topic}-key"

    def field(self, name: str) -> ContractField:
        return next(f for f in self.fields if f.name == name)


def load_contracts(directory: Path) -> list[Contract]:
    paths = sorted(directory.glob("*.yaml"))
    if not paths:
        raise FileNotFoundError(f"no contracts in {directory}")
    return [Contract.model_validate(yaml.safe_load(p.read_text())) for p in paths]


# --------------------------------------------------------------------------- source checks
def source_columns(conn: psycopg.Connection, table: str) -> dict[str, tuple[str, bool]]:
    """column -> (postgres data_type, is_required) from information_schema."""
    schema, name = table.split(".", 1)
    rows = conn.execute(
        """SELECT column_name, data_type, is_nullable = 'NO'
           FROM information_schema.columns WHERE table_schema = %s AND table_name = %s""",
        (schema, name),
    ).fetchall()
    return {r[0]: (r[1], r[2]) for r in rows}


def check_source(conn: psycopg.Connection, contract: Contract) -> list[str]:
    """Violations of the contract by the current Postgres schema (empty list = OK)."""
    cols = source_columns(conn, contract.table)
    if not cols:
        return [f"{contract.table}: table not found"]
    problems = []
    for f in contract.fields:
        if f.name not in cols:
            problems.append(f"{contract.table}.{f.name}: contracted column is missing")
            continue
        pg_type, required = cols[f.name]
        logical = PG_TYPES.get(pg_type)
        if logical != f.type:
            problems.append(
                f"{contract.table}.{f.name}: type {pg_type} ({logical}) != contract {f.type}"
            )
        if f.required and not required:
            problems.append(
                f"{contract.table}.{f.name}: contract says required, column is nullable"
            )
    return problems


# --------------------------------------------------------------------------- registry checks
def _avro_logical(avro_type: Any) -> tuple[str | None, bool]:
    """Avro field type -> (contract type, required)."""
    required = True
    if isinstance(avro_type, list):  # union with null = optional
        non_null = [t for t in avro_type if t != "null"]
        required = len(non_null) == len(avro_type)
        avro_type = non_null[0] if len(non_null) == 1 else None
    if isinstance(avro_type, dict):
        if avro_type.get("connect.name") == "io.debezium.time.ZonedTimestamp":
            return "timestamp", required
        avro_type = avro_type.get("type")
    if avro_type in ("long", "int", "string", "boolean", "double"):
        return avro_type, required
    return None, required


def value_record(schema: dict[str, Any]) -> dict[str, Any]:
    """The row record inside a Debezium envelope (defined in 'before', referenced by 'after')."""
    before = next(f for f in schema["fields"] if f["name"] == "before")
    return next(t for t in before["type"] if isinstance(t, dict))


def registry_fields(schema_str: str) -> dict[str, tuple[str | None, bool]]:
    record = value_record(json.loads(schema_str))
    return {f["name"]: _avro_logical(f["type"]) for f in record["fields"]}


class Registry:
    """Minimal Schema Registry REST client (the Confluent API, which Redpanda implements)."""

    def __init__(self, url: str) -> None:
        self.http = httpx.Client(base_url=url, timeout=15)

    def latest(self, subject: str) -> dict[str, Any] | None:
        r = self.http.get(f"/subjects/{subject}/versions/latest")
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()

    def versions(self, subject: str) -> list[int]:
        r = self.http.get(f"/subjects/{subject}/versions")
        return [] if r.status_code == 404 else r.json()

    def set_compatibility(self, subject: str, level: str) -> None:
        self.http.put(f"/config/{subject}", json={"compatibility": level}).raise_for_status()

    def compatibility(self, subject: str) -> str | None:
        r = self.http.get(f"/config/{subject}", params={"defaultToGlobal": "true"})
        if r.status_code == 404:
            return None
        body = r.json()
        return body.get("compatibilityLevel") or body.get("compatibility")

    def is_compatible(self, subject: str, schema: dict[str, Any]) -> tuple[bool, list[str]]:
        r = self.http.post(
            f"/compatibility/subjects/{subject}/versions/latest",
            params={"verbose": "true"},
            json={"schema": json.dumps(schema)},
        )
        r.raise_for_status()
        body = r.json()
        return bool(body["is_compatible"]), body.get("messages", [])


def check_registry(registry: Registry, contract: Contract) -> list[str]:
    latest = registry.latest(contract.value_subject)
    if latest is None:
        return [f"{contract.value_subject}: no schema registered yet"]
    fields = registry_fields(latest["schema"])
    problems = []
    for f in contract.fields:
        if f.name not in fields:
            problems.append(
                f"{contract.value_subject}.{f.name}: missing from the registered schema"
            )
            continue
        logical, required = fields[f.name]
        if logical != f.type:
            problems.append(
                f"{contract.value_subject}.{f.name}: schema type {logical} != contract {f.type}"
            )
        if f.required and not required:
            problems.append(
                f"{contract.value_subject}.{f.name}: optional in schema, required in contract"
            )
    level = registry.compatibility(contract.value_subject)
    if level != contract.compatibility:
        problems.append(
            f"{contract.value_subject}: compatibility {level} != contract {contract.compatibility}"
        )
    return problems


def apply_compatibility(registry: Registry, contract: Contract) -> None:
    """Works before the subject exists, so it can run before the connector's first schema."""
    registry.set_compatibility(contract.value_subject, contract.compatibility)
    registry.set_compatibility(contract.key_subject, contract.compatibility)


# --------------------------------------------------------------------------- what-if changes
def schema_variants(schema: dict[str, Any], contract: Contract) -> dict[str, dict[str, Any]]:
    """Candidate producer changes, to ask the registry 'would you accept this?'."""
    variants: dict[str, dict[str, Any]] = {}
    required = [
        f.name for f in contract.fields if f.required and f.name not in contract.primary_key
    ]
    int_field = next(
        (
            f
            for f in contract.fields
            if f.type == "int"
            and f.required
            and f.name not in contract.primary_key
            and f.name not in required[:1]
        ),
        None,
    )

    v = copy.deepcopy(schema)
    value_record(v)["fields"].append(
        {"name": "loyalty_tier", "type": ["null", "string"], "default": None}
    )
    variants["add an optional column (nullable, default null)"] = v

    v = copy.deepcopy(schema)
    value_record(v)["fields"].append({"name": "loyalty_tier", "type": "string"})
    variants["add a required column (NOT NULL, no default)"] = v

    if required:
        v = copy.deepcopy(schema)
        rec = value_record(v)
        rec["fields"] = [f for f in rec["fields"] if f["name"] != required[0]]
        variants[f"drop a required column ({required[0]})"] = v

    if int_field:
        v = copy.deepcopy(schema)
        for f in value_record(v)["fields"]:
            if f["name"] == int_field.name:
                f["type"] = "string"
        variants[f"change a column's type ({int_field.name}: int -> string)"] = v
    return variants
