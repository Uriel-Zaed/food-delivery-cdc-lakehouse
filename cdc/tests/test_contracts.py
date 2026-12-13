"""Unit tests for data contracts: parsing, Avro schema reading, what-if variants."""

import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from cdc_tools.contracts import Contract, load_contracts, registry_fields, schema_variants

CONTRACTS = Path(__file__).resolve().parents[2] / "contracts"


def debezium_schema(fields: list[dict]) -> str:
    """A minimal Debezium envelope: 'before' defines the row record, 'after' references it."""
    value = {"type": "record", "name": "Value", "namespace": "cdc.app.orders", "fields": fields}
    return json.dumps(
        {
            "type": "record",
            "name": "Envelope",
            "fields": [
                {"name": "before", "type": ["null", value], "default": None},
                {"name": "after", "type": ["null", "cdc.app.orders.Value"], "default": None},
                {"name": "op", "type": "string"},
            ],
        }
    )


def test_every_contract_in_the_repo_is_valid():
    contracts = load_contracts(CONTRACTS)
    assert {c.dataset for c in contracts} >= {"orders", "order_items", "customers", "menu_items"}
    for c in contracts:
        assert c.topic == f"cdc.{c.table}"
        assert c.compatibility == "FULL_TRANSITIVE"


def test_primary_key_must_be_a_required_field():
    with pytest.raises(ValidationError, match="primary key"):
        Contract(
            dataset="x",
            version=1,
            owner="o",
            description="d",
            table="app.x",
            topic="cdc.app.x",
            primary_key=["id"],
            freshness_minutes=5,
            fields=[{"name": "id", "type": "long", "required": False}],
        )


def test_registry_fields_reads_types_and_optionality():
    schema = debezium_schema(
        [
            {"name": "order_id", "type": "long"},
            {"name": "promo_code", "type": ["null", "string"], "default": None},
            {
                "name": "placed_at",
                "type": {"type": "string", "connect.name": "io.debezium.time.ZonedTimestamp"},
            },
        ]
    )
    assert registry_fields(schema) == {
        "order_id": ("long", True),
        "promo_code": ("string", False),
        "placed_at": ("timestamp", True),
    }


def test_schema_variants_cover_additive_and_breaking_changes():
    orders = next(c for c in load_contracts(CONTRACTS) if c.dataset == "orders")
    schema = json.loads(
        debezium_schema(
            [
                {"name": "order_id", "type": "long"},
                {"name": "restaurant_id", "type": "long"},
                {"name": "subtotal_cents", "type": "int"},
            ]
        )
    )
    variants = schema_variants(schema, orders)
    names = list(variants)
    assert any("optional" in n for n in names)
    assert any("required column (NOT NULL" in n for n in names)
    assert any(n.startswith("drop") for n in names)
    assert any("int -> string" in n for n in names)
    # The original schema is never modified.
    assert len(schema["fields"][0]["type"][1]["fields"]) == 3
