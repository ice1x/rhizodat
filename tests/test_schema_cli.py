"""``rhizodat schema``: the entity schema file of an application's types."""

import json
from pathlib import Path

import pytest

from rhizodat.check import main
from rhizodat.core.schema import EntitySchema

APP = """
import datetime as dt
from rhizodat.core.mapping import Ref, entity

@entity(stores={"pg": ["name"]}, name="shop.Customer")
class Customer:
    name: str

@entity(stores={"pg": ["customer"], "ch": ["placed"]}, name="shop.Order")
class Order:
    customer: Ref[Customer]
    placed: dt.datetime

class NotAnEntity:
    pass
"""


@pytest.fixture
def app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    name = f"schema_app_{tmp_path.name.replace('-', '_')}"
    (tmp_path / f"{name}.py").write_text(APP)
    monkeypatch.syspath_prepend(str(tmp_path))
    return name


def test_every_entity_of_a_module(app: str, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["schema", app, "--store", "pg=postgres", "--store", "ch=clickhouse"]) == 0
    schema = EntitySchema.decode(capsys.readouterr().out.encode())
    assert [t.type_name for t in schema.types] == ["shop.Customer", "shop.Order"]
    assert schema.type("shop.Order").parts[1].fields[0].type == "DateTime64(6, 'UTC')"


def test_one_class_into_a_file(app: str, tmp_path: Path) -> None:
    out = tmp_path / "schema.json"
    args = ["schema", f"{app}:Customer", "--store", "pg=postgres", "-o", str(out)]
    assert main(args) == 0
    assert [t["type"] for t in json.loads(out.read_text())["types"]] == ["shop.Customer"]


def test_the_iceberg_namespace(app: str, capsys: pytest.CaptureFixture[str]) -> None:
    args = ["schema", f"{app}:Customer", "--store", "pg=iceberg", "--parts-namespace", "p"]
    assert main(args) == 0
    assert EntitySchema.decode(capsys.readouterr().out.encode()).types[0].parts[0].table == (
        "p.shop_customer"
    )


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["{app}", "--store", "pg=postgres"], "'ch'"),
        (["{app}", "--store", "pg"], "NAME=KIND"),
        (["no_such_module_xyz", "--store", "pg=postgres"], "no_such_module_xyz"),
        (["{app}:Missing", "--store", "pg=postgres"], "Missing"),
        (["{app}:NotAnEntity", "--store", "pg=postgres"], "NotAnEntity"),
        (["json", "--store", "pg=postgres"], "no @entity"),
    ],
)
def test_refusals(
    app: str, args: list[str], message: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["schema", *(a.format(app=app) for a in args)]) == 2
    assert message in capsys.readouterr().err
