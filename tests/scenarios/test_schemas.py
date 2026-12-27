"""Every scenario's entity types as an entity schema file: what a server running
the scenario would read (``rhizodat schema``)."""

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest

from rhizodat.core.mapping import is_entity, mapping_of
from rhizodat.core.schema import EntitySchema, schema_of

HERE = Path(__file__).parent
KINDS = {
    "test_bug_tracker": {"pg": "postgres", "lake": "iceberg"},
    "test_cloud_ops": {"inventory": "postgres", "topology": "drevo", "lake": "iceberg"},
    "test_erp": {"books": "postgres", "ledger": "clickhouse"},
    "test_story_editor": {"text": "postgres", "graph": "drevo", "lake": "iceberg"},
    "test_task_manager": {"work": "postgres", "graph": "drevo"},
}


def scenario(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"schema_{name}", HERE / f"{name}.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_every_scenario_is_listed() -> None:
    assert {p.stem for p in HERE.glob("test_*.py")} - {"test_schemas"} == set(KINDS)


@pytest.mark.parametrize("name", sorted(KINDS))
def test_a_scenario_has_a_schema(name: str) -> None:
    module = scenario(name)
    types = [v for v in vars(module).values() if is_entity(v) and v.__module__ == module.__name__]
    assert types
    schema = schema_of(types, KINDS[name])
    assert EntitySchema.decode(schema.encode()) == schema
    assert {t.type_name for t in schema.types} == {mapping_of(t).type_name for t in types}
    used = {p.store for t in schema.types for p in t.parts}
    assert used <= set(KINDS[name])
