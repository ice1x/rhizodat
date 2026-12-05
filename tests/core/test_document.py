"""A Unit of Work as a document: the operations of one transaction as data, so a
client can send them in one request (server mode, model B)."""

# @entity adds dat_id and the service fields at runtime; mypy cannot see them.
# mypy: disable-error-code="attr-defined, call-arg, arg-type, assignment, union-attr"

import datetime as dt
import decimal
import json
import uuid
from collections.abc import Iterator
from typing import Any, cast

import pytest
from faker import Faker

from rhizodat import Rhizodat, VersionConflict
from rhizodat.core.document import (
    Delete,
    DocumentError,
    Execute,
    Restore,
    UnitDocument,
    Write,
    add,
    apply,
    delete,
    execute,
    restore,
    save,
    update,
)
from rhizodat.core.journal import MemoryJournal
from rhizodat.core.mapping import Ref, entity
from rhizodat.core.repository import EntityExists
from rhizodat.testing.memory import MemoryEntityStore


@entity(stores={"pg": ["name", "joined"]}, name="crm.Customer")
class Customer:
    name: str
    joined: dt.date | None = None


@entity(stores={"pg": ["customer", "total", "tags"]}, name="crm.Order", soft_delete=True)
class Order:
    customer: Ref[Customer]
    total: decimal.Decimal
    tags: list[str]


@entity(stores={"pg": ["plan"]}, name="crm.Contract", valid_time=True)
class Contract:
    plan: str


TYPES = (Customer, Order, Contract)


@pytest.fixture
def dat() -> Iterator[Rhizodat]:
    d = Rhizodat(stores={"pg": MemoryEntityStore("pg")}, journal=MemoryJournal())
    yield d
    d.close()


def run(dat: Rhizodat, doc: UnitDocument) -> list[Any]:
    """The document through the wire and into one transaction."""
    wire = UnitDocument.decode(doc.encode())
    return cast("list[Any]", dat.transactional(lambda uow: apply(uow, wire, TYPES))().value)


# --- building and encoding -------------------------------------------------------------


def test_an_entity_becomes_a_write_of_its_fields(faker: Faker) -> None:
    c = Customer(name=faker.name(), joined=faker.date_object())
    o = Order(customer=Ref.to(c), total=decimal.Decimal("12.50"), tags=["a", "b"])
    assert add(c) == Write("add", "crm.Customer", c.dat_id, {"name": c.name, "joined": c.joined})
    w = add(o)
    assert w.fields == {"customer": c.dat_id, "total": decimal.Decimal("12.50"), "tags": ["a", "b"]}
    assert w.dat_version is None


def test_an_update_carries_the_version_it_was_read_at(faker: Faker) -> None:
    c = Customer(name=faker.name())
    assert update(c).dat_version is None
    c.dat_version = 7
    assert update(c) == Write("update", "crm.Customer", c.dat_id, update(c).fields, 7)
    assert save(c).op == "save"
    assert save(c).dat_version == 7


def test_valid_time_travels_with_the_fields(faker: Faker) -> None:
    start = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    k = Contract(plan=faker.word(), valid_from=start)
    assert add(k).fields == {"plan": k.plan, "valid_from": start, "valid_to": None}


def test_deletes_restores_and_statements(faker: Faker) -> None:
    dat_id = uuid.uuid4()
    assert delete(Order, dat_id) == Delete("crm.Order", dat_id, None)
    assert delete(Order, dat_id, expected_version=3) == Delete("crm.Order", dat_id, 3)
    assert restore(Order, dat_id) == Restore("crm.Order", dat_id)
    assert execute("pg", "SELECT 1") == Execute("pg", "SELECT 1", None)
    assert execute("pg", "SELECT %s", [1]).params == [1]


def test_a_document_survives_the_wire(faker: Faker) -> None:
    c = Customer(name=faker.name(), joined=dt.date(2026, 3, 1))
    c.dat_version = 2**60  # HLC values pass 2**53: exact, not a float
    doc = UnitDocument(
        (
            add(Order(customer=Ref.to(c), total=decimal.Decimal("1.10"), tags=[])),
            update(c),
            delete(Order, uuid.uuid4(), expected_version=5),
            restore(Order, uuid.uuid4()),
            execute(
                "ch", "SELECT {n:Int64}", {"n": 1, "at": dt.datetime(2026, 1, 1, tzinfo=dt.UTC)}
            ),
            execute("pg", "SELECT %s", [b"\x00", float("inf")]),
            execute("pg", "SELECT 1"),
        )
    )
    raw = doc.encode()
    assert UnitDocument.decode(raw) == doc
    wire = json.loads(raw)
    assert wire["v"] == 1
    assert wire["ops"][1]["dat_version"] == 2**60
    assert wire["ops"][0]["fields"]["total"] == {"$": "decimal", "v": "1.10"}
    assert "dat_version" not in wire["ops"][0]  # nothing to check on an add


def test_an_unstorable_field_is_refused_when_encoding() -> None:
    doc = UnitDocument((Write("add", "t", uuid.uuid4(), {"x": object()}),))
    with pytest.raises(DocumentError, match="'x'"):
        doc.encode()


@pytest.mark.parametrize(
    "doc",
    [
        {"v": 2, "ops": []},
        {"v": 1, "ops": []},
        {"v": 1, "ops": {}},
        {"v": 1},
        {"v": 1, "ops": [{"op": "drop", "type": "t", "dat_id": str(uuid.uuid4())}]},
        {"v": 1, "ops": [{"op": "add", "type": "t", "dat_id": "nope", "fields": {}}]},
        {"v": 1, "ops": [{"op": "add", "type": "", "dat_id": str(uuid.uuid4()), "fields": {}}]},
        {"v": 1, "ops": [{"op": "add", "type": "t", "dat_id": str(uuid.uuid4())}]},
        {
            "v": 1,
            "ops": [
                {
                    "op": "add",
                    "type": "t",
                    "dat_id": str(uuid.uuid4()),
                    "fields": {},
                    "dat_version": 1,
                }
            ],
        },
        {
            "v": 1,
            "ops": [
                {
                    "op": "update",
                    "type": "t",
                    "dat_id": str(uuid.uuid4()),
                    "fields": {},
                    "dat_version": True,
                }
            ],
        },
        {
            "v": 1,
            "ops": [
                {
                    "op": "update",
                    "type": "t",
                    "dat_id": str(uuid.uuid4()),
                    "fields": {},
                    "dat_version": 1.5,
                }
            ],
        },
        {
            "v": 1,
            "ops": [
                {
                    "op": "update",
                    "type": "t",
                    "dat_id": str(uuid.uuid4()),
                    "fields": {"x": {"a": 1}},
                }
            ],
        },
        {"v": 1, "ops": [{"op": "restore", "type": "t", "dat_id": str(uuid.uuid4()), "extra": 1}]},
        {"v": 1, "ops": [{"op": "execute", "store": "pg", "statement": 1}]},
        {"v": 1, "ops": [{"op": "execute", "store": "pg", "statement": "x", "params": "y"}]},
    ],
)
def test_a_malformed_document_is_refused(doc: dict[str, Any]) -> None:
    with pytest.raises(DocumentError):
        UnitDocument.decode(json.dumps(doc).encode())


def test_a_document_that_is_not_json_is_refused() -> None:
    with pytest.raises(DocumentError):
        UnitDocument.decode(b"{")
    with pytest.raises(DocumentError):
        UnitDocument.decode(b"[]")


# --- applying -----------------------------------------------------------------------------


def test_a_document_writes_through_the_repositories(dat: Rhizodat, faker: Faker) -> None:
    c = Customer(name=faker.name(), joined=faker.date_object())
    o = Order(customer=Ref.to(c), total=decimal.Decimal("9.99"), tags=["x"])
    run(dat, UnitDocument((add(c), add(o))))
    assert dat.repository(Customer).get(c.dat_id) == c
    got = dat.repository(Order).get(o.dat_id)
    assert got == o
    assert isinstance(got.customer, Ref)


def test_an_update_from_a_stale_read_conflicts(dat: Rhizodat, faker: Faker) -> None:
    customers = dat.repository(Customer)
    c = Customer(name=faker.name())
    customers.add(c)
    stale = customers.get(c.dat_id)
    fresh = customers.get(c.dat_id)
    fresh.name = faker.name()
    customers.update(fresh)

    stale.name = faker.name()
    with pytest.raises(VersionConflict):
        run(dat, UnitDocument((update(stale),)))
    assert customers.get(c.dat_id).name == fresh.name
    run(dat, UnitDocument((save(customers.get(c.dat_id)),)))


def test_deletes_and_restores_check_what_they_name(dat: Rhizodat, faker: Faker) -> None:
    c = Customer(name=faker.name())
    o = Order(customer=Ref.to(c), total=decimal.Decimal(1), tags=[])
    first = dat.repository(Order).add(o).dat_tx_time
    o.tags = ["late"]
    dat.repository(Order).update(o)
    with pytest.raises(VersionConflict):
        run(dat, UnitDocument((delete(Order, o.dat_id, expected_version=first),)))
    run(dat, UnitDocument((delete(Order, o.dat_id, expected_version=o.dat_version),)))
    assert dat.repository(Order).get(o.dat_id) is None
    run(dat, UnitDocument((restore(Order, o.dat_id),)))
    assert dat.repository(Order).get(o.dat_id).tags == ["late"]


def test_valid_time_is_applied(dat: Rhizodat, faker: Faker) -> None:
    start = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    k = Contract(plan=faker.word(), valid_from=start)
    run(dat, UnitDocument((add(k),)))
    assert dat.repository(Contract).get(k.dat_id).valid_from == start


def test_the_document_is_one_transaction(dat: Rhizodat, faker: Faker) -> None:
    c = Customer(name=faker.name())
    dat.repository(Customer).add(c)
    other = Customer(name=faker.name())
    with pytest.raises(EntityExists):
        run(dat, UnitDocument((add(other), add(c))))
    assert dat.repository(Customer).get(other.dat_id) is None


def test_statements_run_on_the_named_store(dat: Rhizodat) -> None:
    class Probe:
        def __init__(self) -> None:
            self.seen: list[tuple[str, Any]] = []

        def execute(self, statement: str, params: Any = None) -> str:
            self.seen.append((statement, params))
            return "result"

    probe = Probe()

    class Uow:
        def store(self, name: str) -> Probe:
            assert name == "pg"
            return probe

    got = apply(Uow(), UnitDocument((execute("pg", "SELECT %s", [1]), execute("pg", "X"))), TYPES)
    assert got == ["result", "result"]
    assert probe.seen == [("SELECT %s", [1]), ("X", None)]


def test_an_unknown_type_or_field_is_refused(dat: Rhizodat, faker: Faker) -> None:
    dat_id = uuid.uuid4()
    with pytest.raises(DocumentError, match=r"crm\.Nope"):
        run(dat, UnitDocument((Write("add", "crm.Nope", dat_id, {}),)))
    with pytest.raises(DocumentError, match="'age'"):
        run(dat, UnitDocument((Write("add", "crm.Customer", dat_id, {"name": "x", "age": 1}),)))
    with pytest.raises(DocumentError, match="dat_version"):
        run(
            dat,
            UnitDocument((Write("add", "crm.Customer", dat_id, {"name": "x", "dat_version": 1}),)),
        )


def test_two_types_with_one_name_are_refused() -> None:
    @entity(stores={"pg": ["x"]}, name="crm.Customer")
    class Twin:
        x: int

    with pytest.raises(DocumentError, match=r"crm\.Customer"):
        apply(object(), UnitDocument((restore(Twin, uuid.uuid4()),)), (Customer, Twin))
