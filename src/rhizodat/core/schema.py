"""The entity schema file: entity types as data.

A process without the application's classes (the Rust server) needs to know
each entity type: which fields live in which store, how each store types them,
which are references or vectors, valid time and soft delete. ``schema_of``
derives that from ``@entity`` types with the store adapters' own rules (the
same ones the native facade hands to the core), so the file and the
in-process facades always agree. The file is versioned JSON::

    {"v": 1, "types": [{
        "type": "crm.Order", "valid_time": false,
        "soft_delete": null | {"window_ms": 7200000 | null},
        "parts": [{"store": "pg", "kind": "postgres", "table": "crm_order",
                   "fields": [{"name": "customer", "type": "uuid",
                               "ref": "crm.Customer"}, ...]}]}]}

- ``kind`` is ``postgres``, ``clickhouse``, ``drevo`` or ``iceberg``; a field's
  ``type`` is one of that kind's closed set (a server puts it into DDL, so
  nothing else is accepted); ``ref`` names a reference's target type and
  ``vector`` a vector field's dimensions;
- ``table`` is the part's table (drevo: label), lower-case ``[a-z0-9_]``;
  an Iceberg table is ``namespace.table``;
- every field lives in exactly one part, except ``valid_from`` /
  ``valid_to``, which every part of a valid-time type carries last;
- ``soft_delete.window_ms`` ``null`` is the server's default window.

The format is pinned by ``conformance/entity_schema.json``.
"""

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from rhizodat.core.mapping import mapping_of
from rhizodat.core.parts import VALIDITY, Part

__all__ = [
    "KINDS",
    "EntitySchema",
    "SchemaError",
    "SchemaField",
    "SchemaPart",
    "SchemaType",
    "schema_of",
]

_VERSION = 1
KINDS: Mapping[str, frozenset[str]] = {
    "postgres": frozenset(
        {
            "text",
            "boolean",
            "bigint",
            "double precision",
            "numeric",
            "timestamptz",
            "date",
            "uuid",
            "bytea",
            "jsonb",
        }
    ),
    "clickhouse": frozenset(
        {"String", "Bool", "Int64", "Float64", "DateTime64(6, 'UTC')", "Date32", "UUID", "json"}
    ),
    "drevo": frozenset({"native", "uuid", "json"}),
    "iceberg": frozenset(
        {"string", "boolean", "long", "double", "binary", "timestamptz", "date", "id", "json"}
    ),
}
"""Each store kind and the field types its parts may have."""

_TABLE = re.compile(r"[a-z][a-z0-9_]{0,62}")


class SchemaError(ValueError):
    """Not an entity schema, or types that cannot become one."""


@dataclass(frozen=True, slots=True)
class SchemaField:
    name: str
    type: str
    """The store's type for the field (one of ``KINDS[kind]``)."""
    ref: str | None = None
    """A reference's target type name."""
    vector: int | None = None
    """A vector field's dimensions."""


@dataclass(frozen=True, slots=True)
class SchemaPart:
    store: str
    kind: str
    table: str
    fields: tuple[SchemaField, ...]


@dataclass(frozen=True, slots=True)
class SchemaType:
    type_name: str
    parts: tuple[SchemaPart, ...]
    valid_time: bool = False
    soft_delete: bool = False
    soft_delete_window_ms: int | None = None
    """The type's own window; ``None``: the default."""


@dataclass(frozen=True, slots=True)
class EntitySchema:
    types: tuple[SchemaType, ...]

    def type(self, type_name: str) -> SchemaType:
        for t in self.types:
            if t.type_name == type_name:
                return t
        raise KeyError(f"no entity type {type_name!r} in the schema")

    def encode(self) -> bytes:
        doc = {"v": _VERSION, "types": [_encode_type(t) for t in self.types]}
        return json.dumps(doc, ensure_ascii=False, indent=2).encode() + b"\n"

    @classmethod
    def decode(cls, raw: bytes) -> "EntitySchema":
        try:
            doc = json.loads(raw)
        except ValueError as exc:
            raise SchemaError(f"not JSON: {exc}") from None
        if not isinstance(doc, dict):
            raise SchemaError("a schema is a JSON object")
        _keys(doc, "the schema", {"v", "types"})
        if type(doc["v"]) is not int or doc["v"] != _VERSION:
            raise SchemaError(f"unsupported schema version {doc['v']!r}")
        types = doc["types"]
        if not isinstance(types, list) or not types:
            raise SchemaError("types must be a non-empty list")
        schema = cls(tuple(_decode_type(i, t) for i, t in enumerate(types)))
        _check(schema)
        return schema


# --- from @entity types ----------------------------------------------------------------------


def _fields(
    part: Part, kind: str, refs: Mapping[str, str], vectors: Mapping[str, int]
) -> tuple[SchemaField, ...]:
    from rhizodat.adapters import clickhouse, drevo, iceberg, postgres

    match kind:
        case "postgres":
            typed = postgres.part_columns(part)
        case "clickhouse":
            typed = clickhouse.part_columns(part)
        case "drevo":
            typed = [(f, k) for f, k, _ in drevo.part_fields(part)]
        case _:
            typed = iceberg.part_fields(part)
    return tuple(SchemaField(f, t, refs.get(f), vectors.get(f)) for f, t in typed)


def schema_of(
    types: Iterable[type], stores: Mapping[str, str], *, parts_namespace: str = "dat"
) -> EntitySchema:
    """The schema of ``types``; ``stores`` names each store's kind (``postgres``,
    ``clickhouse``, ``drevo``, ``iceberg``); Iceberg parts live in
    ``parts_namespace``, as in ``IcebergStore``."""
    out: list[SchemaType] = []
    for cls in types:
        mapping = mapping_of(cls)
        refs, vectors = mapping.refs, mapping.vectors()
        parts = []
        for store in mapping.stores:
            kind = stores.get(store)
            if kind is None:
                raise SchemaError(f"{mapping.type_name}: no kind given for store {store!r}")
            if kind not in KINDS:
                raise SchemaError(f"store {store!r}: unknown kind {kind!r}")
            part = Part.of(cls, store)
            table = f"{parts_namespace}.{part.table}" if kind == "iceberg" else part.table
            parts.append(SchemaPart(store, kind, table, _fields(part, kind, refs, vectors)))
        window = mapping.soft_delete_window
        out.append(
            SchemaType(
                mapping.type_name,
                tuple(parts),
                valid_time=mapping.valid_time,
                soft_delete=mapping.soft_delete,
                soft_delete_window_ms=None
                if window is None
                else window // timedelta(milliseconds=1),
            )
        )
    schema = EntitySchema(tuple(out))
    _check(schema)
    return schema


# --- the file ----------------------------------------------------------------------------------


def _encode_type(t: SchemaType) -> dict[str, Any]:
    return {
        "type": t.type_name,
        "valid_time": t.valid_time,
        "soft_delete": {"window_ms": t.soft_delete_window_ms} if t.soft_delete else None,
        "parts": [
            {
                "store": p.store,
                "kind": p.kind,
                "table": p.table,
                "fields": [
                    {"name": f.name, "type": f.type}
                    | ({"ref": f.ref} if f.ref is not None else {})
                    | ({"vector": f.vector} if f.vector is not None else {})
                    for f in p.fields
                ],
            }
            for p in t.parts
        ],
    }


def _keys(
    doc: dict[str, Any], what: str, required: set[str], optional: frozenset[str] = frozenset()
) -> None:
    missing = required - set(doc)
    if missing:
        raise SchemaError(f"{what} lacks {sorted(missing)!r}")
    unknown = set(doc) - required - optional
    if unknown:
        raise SchemaError(f"{what} has unknown keys {sorted(unknown)!r}")


def _text(value: Any, what: str) -> str:  # noqa: ANN401 - JSON value
    if not isinstance(value, str) or not value or "\x00" in value:
        raise SchemaError(f"{what} must be a non-empty string")
    return value


def _count(value: Any, what: str) -> int:  # noqa: ANN401 - JSON value
    if type(value) is not int or value < 1 or value >= 2**63:
        raise SchemaError(f"{what} must be a positive 64-bit integer")
    return value


def _object(value: Any, what: str) -> dict[str, Any]:  # noqa: ANN401 - JSON value
    if not isinstance(value, dict):
        raise SchemaError(f"{what} is not an object")
    return value


def _list(value: Any, what: str) -> list[Any]:  # noqa: ANN401 - JSON value
    if not isinstance(value, list) or not value:
        raise SchemaError(f"{what} must be a non-empty list")
    return value


def _decode_field(value: Any, what: str) -> SchemaField:  # noqa: ANN401 - JSON value
    doc = _object(value, what)
    _keys(doc, what, {"name", "type"}, frozenset({"ref", "vector"}))
    return SchemaField(
        _text(doc["name"], f"{what}: name"),
        _text(doc["type"], f"{what}: type"),
        None if "ref" not in doc else _text(doc["ref"], f"{what}: ref"),
        None if "vector" not in doc else _count(doc["vector"], f"{what}: vector"),
    )


def _decode_part(value: Any, what: str) -> SchemaPart:  # noqa: ANN401 - JSON value
    doc = _object(value, what)
    _keys(doc, what, {"store", "kind", "table", "fields"})
    fields = _list(doc["fields"], f"{what}: fields")
    return SchemaPart(
        _text(doc["store"], f"{what}: store"),
        _text(doc["kind"], f"{what}: kind"),
        _text(doc["table"], f"{what}: table"),
        tuple(_decode_field(f, f"{what}, field {i}") for i, f in enumerate(fields)),
    )


def _decode_type(i: int, value: Any) -> SchemaType:  # noqa: ANN401 - JSON value
    what = f"type {i}"
    doc = _object(value, what)
    _keys(doc, what, {"type", "valid_time", "soft_delete", "parts"})
    if not isinstance(doc["valid_time"], bool):
        raise SchemaError(f"{what}: valid_time must be true or false")
    soft, window = doc["soft_delete"], None
    if soft is not None:
        _keys(_object(soft, f"{what}: soft_delete"), f"{what}: soft_delete", {"window_ms"})
        if soft["window_ms"] is not None:
            window = _count(soft["window_ms"], f"{what}: soft_delete.window_ms")
    parts = _list(doc["parts"], f"{what}: parts")
    return SchemaType(
        _text(doc["type"], f"{what}: type"),
        tuple(_decode_part(p, f"{what}, part {j}") for j, p in enumerate(parts)),
        valid_time=doc["valid_time"],
        soft_delete=soft is not None,
        soft_delete_window_ms=window,
    )


def _check(schema: EntitySchema) -> None:
    """What one type, part or field cannot check alone."""
    names: set[str] = set()
    for t in schema.types:
        name = t.type_name
        if name in names:
            raise SchemaError(f"two types are named {name!r}")
        names.add(name)
        stores: set[str] = set()
        owned: set[str] = set()
        for p in t.parts:
            where = f"{name}, store {p.store!r}"
            if p.store in stores:
                raise SchemaError(f"{name}: two parts in store {p.store!r}")
            stores.add(p.store)
            if p.kind not in KINDS:
                raise SchemaError(f"{where}: unknown kind {p.kind!r}")
            tables = p.table.split(".") if p.kind == "iceberg" else [p.table]
            if len(tables) != (2 if p.kind == "iceberg" else 1) or not all(
                _TABLE.fullmatch(x) for x in tables
            ):
                raise SchemaError(f"{where}: invalid table {p.table!r}")
            own = [f.name for f in p.fields if not (t.valid_time and f.name in VALIDITY)]
            if t.valid_time and tuple(f.name for f in p.fields[-2:]) != VALIDITY:
                raise SchemaError(f"{where}: a valid-time part ends with valid_from, valid_to")
            for f in p.fields:
                if f.type not in KINDS[p.kind]:
                    raise SchemaError(
                        f"{where}: {f.name!r} has type {f.type!r}, not a {p.kind} one"
                    )
            for field_name in own:
                if field_name.startswith("dat_") or field_name in VALIDITY:
                    raise SchemaError(f"{where}: {field_name!r} is a reserved name")
                if field_name in owned:
                    raise SchemaError(f"{name}: field {field_name!r} is in two parts")
                owned.add(field_name)
