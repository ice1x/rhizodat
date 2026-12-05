"""The entity schema file: entity types as data, for a process that has no Python
classes (the Rust server). Generated from ``@entity`` types; every field type
comes from the store adapter's own rules."""

import datetime as dt
import decimal
import json
from datetime import timedelta
from typing import Annotated, Any

import pytest

from rhizodat.core.mapping import Ref, entity
from rhizodat.core.schema import (
    EntitySchema,
    SchemaError,
    SchemaField,
    SchemaPart,
    SchemaType,
    schema_of,
)
from rhizodat.core.vectors import Vector


@entity(stores={"pg": ["name", "joined"], "graph": ["name_key"]}, name="crm.Customer")
class Customer:
    name: str
    joined: dt.date | None
    name_key: str


@entity(
    stores={"pg": ["customer", "total"], "ch": ["placed", "lines"], "lake": ["raw", "count"]},
    name="crm.Order",
    soft_delete=timedelta(hours=2),
)
class Order:
    customer: Ref[Customer]
    total: decimal.Decimal
    placed: dt.datetime
    lines: list[str]
    raw: bytes
    count: int


@entity(stores={"graph": ["owner", "note"]}, name="crm.Contract", valid_time=True, soft_delete=True)
class Contract:
    owner: Ref[Customer]
    note: Annotated[list[float], Vector(3)]


STORES = {"pg": "postgres", "graph": "drevo", "ch": "clickhouse", "lake": "iceberg"}


def test_types_become_parts_typed_by_each_store() -> None:
    schema = schema_of([Customer, Order, Contract], STORES)
    customer, order, contract = schema.types
    assert customer == SchemaType(
        "crm.Customer",
        (
            SchemaPart(
                "pg",
                "postgres",
                "crm_customer",
                (SchemaField("name", "text"), SchemaField("joined", "date")),
            ),
            SchemaPart("graph", "drevo", "crm_customer", (SchemaField("name_key", "native"),)),
        ),
    )
    assert order.soft_delete is True
    assert order.soft_delete_window_ms == 2 * 3600 * 1000
    assert order.parts == (
        SchemaPart(
            "pg",
            "postgres",
            "crm_order",
            (SchemaField("customer", "uuid", ref="crm.Customer"), SchemaField("total", "numeric")),
        ),
        SchemaPart(
            "ch",
            "clickhouse",
            "crm_order",
            (SchemaField("placed", "DateTime64(6, 'UTC')"), SchemaField("lines", "json")),
        ),
        SchemaPart(
            "lake",
            "iceberg",
            "dat.crm_order",
            (SchemaField("raw", "binary"), SchemaField("count", "long")),
        ),
    )
    assert contract.valid_time is True
    assert contract.soft_delete is True
    assert contract.soft_delete_window_ms is None  # the server's default window
    assert contract.parts[0].fields == (
        SchemaField("owner", "uuid", ref="crm.Customer"),
        SchemaField("note", "json", vector=3),
        SchemaField("valid_from", "json"),
        SchemaField("valid_to", "json"),
    )


def test_the_iceberg_namespace_is_configurable() -> None:
    schema = schema_of([Order], STORES, parts_namespace="parts")
    assert schema.types[0].parts[2].table == "parts.crm_order"


def test_every_store_needs_a_known_kind() -> None:
    with pytest.raises(SchemaError, match="'graph'"):
        schema_of([Customer], {"pg": "postgres"})
    with pytest.raises(SchemaError, match="mongo"):
        schema_of([Customer], {"pg": "postgres", "graph": "mongo"})


def test_two_types_with_one_name_are_refused() -> None:
    @entity(stores={"pg": ["x"]}, name="crm.Customer")
    class Twin:
        x: int

    with pytest.raises(SchemaError, match=r"crm\.Customer"):
        schema_of([Customer, Twin], STORES)


def test_a_schema_survives_the_file() -> None:
    schema = schema_of([Customer, Order, Contract], STORES)
    raw = schema.encode()
    assert EntitySchema.decode(raw) == schema
    doc = json.loads(raw)
    assert doc["v"] == 1
    assert doc["types"][1]["soft_delete"] == {"window_ms": 7200000}
    assert doc["types"][0]["soft_delete"] is None
    assert doc["types"][2]["soft_delete"] == {"window_ms": None}
    assert doc["types"][0]["parts"][0]["fields"][0] == {"name": "name", "type": "text"}


def test_lookups() -> None:
    schema = schema_of([Customer, Order], STORES)
    assert schema.type("crm.Order").parts[0].store == "pg"
    with pytest.raises(KeyError, match=r"crm\.Nope"):
        schema.type("crm.Nope")


def part(**over: Any) -> dict[str, Any]:
    return {
        "store": "pg",
        "kind": "postgres",
        "table": "t",
        "fields": [{"name": "x", "type": "text"}],
    } | over


def doc(*parts: dict[str, Any], **over: Any) -> dict[str, Any]:
    t = {"type": "t", "valid_time": False, "soft_delete": None, "parts": list(parts) or [part()]}
    return {"v": 1, "types": [t | over]}


@pytest.mark.parametrize(
    "bad",
    [
        {"v": 2, "types": []},
        {"v": 1, "types": []},
        doc(extra=1),
        doc(type=""),
        doc(parts=[]),
        doc(part(), part()),
        doc(part(kind="mongo")),
        doc(part(table="T")),
        doc(part(table="a.b")),
        doc(part(kind="iceberg", table="t", fields=[{"name": "x", "type": "string"}])),
        doc(part(fields=[{"name": "x", "type": "text); DROP TABLE t; --"}])),
        doc(part(fields=[{"name": "dat_id", "type": "text"}])),
        doc(part(fields=[{"name": "x", "type": "text"}, {"name": "x", "type": "text"}])),
        doc(part(fields=[{"name": "x", "type": "text", "vector": 0}])),
        doc(part(fields=[{"name": "x", "type": "text", "ref": ""}])),
        doc(soft_delete={"window_ms": 0}),
        doc(soft_delete=True),
        doc(valid_time=True),
        {"v": 1, "types": [doc()["types"][0], doc()["types"][0]]},
    ],
)
def test_a_malformed_schema_is_refused(bad: dict[str, Any]) -> None:
    with pytest.raises(SchemaError):
        EntitySchema.decode(json.dumps(bad).encode())


def test_a_field_lives_in_one_part() -> None:
    p2 = part(store="graph", kind="drevo", fields=[{"name": "x", "type": "native"}])
    with pytest.raises(SchemaError, match="'x'"):
        EntitySchema.decode(json.dumps(doc(part(), p2)).encode())
