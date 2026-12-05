"""A Unit of Work as a document: one transaction's operations as data.

Over the server (model B, see ``docs/development/server.md``) a client sends a
whole Unit of Work in one request, and the server runs it with no round trip
back. The document is versioned JSON::

    {"v": 1, "ops": [op, ...]}

Each operation is an object named by ``op``; every other key is required
unless marked optional, and no other key is allowed:

- ``add``: ``type`` (the entity's type name), ``dat_id``, ``fields``;
- ``update`` / ``save``: the same, and optional ``dat_version``: the version
  the entity was read at, checked like a repository's ``update`` (absent or
  ``null``: written unchecked);
- ``delete``: ``type``, ``dat_id``, optional ``dat_version`` (the expected
  version); ``restore``: ``type``, ``dat_id``;
- ``execute``: ``store``, ``statement``, optional ``params`` (``null``, a list
  of values or an object of named values), run on the store's branch.

``dat_id`` is a UUID in its hyphenated form; ``dat_version`` an integer (the
HLC value, which passes 2**53: clients must keep it exact). ``fields`` maps
each field name to its value; values, and statement parameters, are tagged
like the journal's row payloads (``rhizodat.core.rows``), so a date, a UUID
or a decimal arrives as one. A reference field carries the target's
``dat_id``; a type with valid time has ``valid_from`` / ``valid_to`` among its
fields. The format is pinned by ``conformance/unit_document.json``.
"""

import json
import uuid
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

from rhizodat.core.mapping import mapping_of
from rhizodat.core.parts import from_storage, to_storage
from rhizodat.core.rows import decode_value, encode_value

__all__ = [
    "Delete",
    "DocumentError",
    "Execute",
    "Op",
    "Restore",
    "UnitDocument",
    "Write",
    "add",
    "apply",
    "delete",
    "execute",
    "restore",
    "save",
    "update",
]

_VERSION = 1
_INT64 = range(-(2**63), 2**63)
_VALIDITY = ("valid_from", "valid_to")


class DocumentError(ValueError):
    """Not a Unit of Work document, or one this process cannot run."""


@dataclass(frozen=True, slots=True)
class Write:
    """``add``, ``update`` or ``save`` of one entity."""

    op: Literal["add", "update", "save"]
    type_name: str
    dat_id: uuid.UUID
    fields: Mapping[str, Any]
    """Field values as stored: a reference is the target's ``dat_id``."""
    dat_version: int | None = None
    """The version the entity was read at; ``None``: written unchecked."""


@dataclass(frozen=True, slots=True)
class Delete:
    type_name: str
    dat_id: uuid.UUID
    dat_version: int | None = None
    """The expected latest version; ``None``: deleted unchecked."""


@dataclass(frozen=True, slots=True)
class Restore:
    type_name: str
    dat_id: uuid.UUID


@dataclass(frozen=True, slots=True)
class Execute:
    """A native statement on one store's branch."""

    store: str
    statement: str
    params: list[Any] | dict[str, Any] | None = None


type Op = Write | Delete | Restore | Execute


@dataclass(frozen=True, slots=True)
class UnitDocument:
    """The operations of one Unit of Work, in order."""

    ops: tuple[Op, ...] = field(default_factory=tuple)

    def encode(self) -> bytes:
        doc = {"v": _VERSION, "ops": [_encode_op(op) for op in self.ops]}
        return json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()

    @classmethod
    def decode(cls, raw: bytes) -> "UnitDocument":
        try:
            doc = json.loads(raw)
        except ValueError as exc:
            raise DocumentError(f"not JSON: {exc}") from None
        if not isinstance(doc, dict):
            raise DocumentError("a document is a JSON object")
        _keys(doc, "the document", {"v", "ops"})
        if type(doc["v"]) is not int or doc["v"] != _VERSION:
            raise DocumentError(f"unsupported document version {doc['v']!r}")
        ops = doc["ops"]
        if not isinstance(ops, list) or not ops:
            raise DocumentError("ops must be a non-empty list")
        return cls(tuple(_decode_op(i, op) for i, op in enumerate(ops)))


# --- building ------------------------------------------------------------------------------


def _write(op: Literal["add", "update", "save"], obj: object) -> Write:
    mapping = mapping_of(type(obj))
    names = mapping.fields + (_VALIDITY if mapping.valid_time else ())
    fields = {f: to_storage(getattr(obj, f)) for f in names}
    version = None if op == "add" else getattr(obj, "dat_version", None)
    return Write(op, mapping.type_name, obj.dat_id, fields, version)  # type: ignore[attr-defined]


def add(obj: object) -> Write:
    return _write("add", obj)


def update(obj: object) -> Write:
    """An update checked against the version ``obj`` was read at, if any."""
    return _write("update", obj)


def save(obj: object) -> Write:
    return _write("save", obj)


def delete(entity_type: type, dat_id: uuid.UUID, *, expected_version: int | None = None) -> Delete:
    return Delete(mapping_of(entity_type).type_name, dat_id, expected_version)


def restore(entity_type: type, dat_id: uuid.UUID) -> Restore:
    return Restore(mapping_of(entity_type).type_name, dat_id)


def execute(
    store: str, statement: str, params: Sequence[Any] | Mapping[str, Any] | None = None
) -> Execute:
    if params is None:
        return Execute(store, statement)
    if isinstance(params, Mapping):
        return Execute(store, statement, dict(params))
    return Execute(store, statement, list(params))


# --- applying ------------------------------------------------------------------------------


def apply(uow: Any, doc: UnitDocument, types: Iterable[type]) -> list[Any]:  # noqa: ANN401 - UnitOfWork or the native one
    """Run ``doc`` in ``uow``: entity operations through ``uow.repository(T)`` for
    the types named in ``types``, statements on ``uow.store(name)``.

    Returns one result per operation: the statement's result, ``None`` for an
    entity operation (its version is the commit's ``dat_tx_time``). Repository
    errors (``VersionConflict``, ``EntityExists``, ...) propagate unchanged.
    """
    known: dict[str, type] = {}
    for t in types:
        name = mapping_of(t).type_name
        if known.setdefault(name, t) is not t:
            raise DocumentError(f"two types are named {name!r}")
    results: list[Any] = []
    for op in doc.ops:
        if isinstance(op, Execute):
            branch = uow.store(op.store)
            got = (
                branch.execute(op.statement)
                if op.params is None
                else branch.execute(op.statement, op.params)
            )
            results.append(got)
            continue
        cls = known.get(op.type_name)
        if cls is None:
            raise DocumentError(f"unknown entity type {op.type_name!r}")
        repo = uow.repository(cls)
        match op:
            case Write():
                getattr(repo, op.op)(_entity(cls, op))
            case Delete():
                repo.delete(op.dat_id, expected_version=op.dat_version)
            case Restore():
                repo.restore(op.dat_id)
        results.append(None)
    return results


def _entity(cls: type, op: Write) -> object:
    mapping = mapping_of(cls)
    allowed = set(mapping.fields) | (set(_VALIDITY) if mapping.valid_time else set())
    unknown = set(op.fields) - allowed
    if unknown:
        raise DocumentError(f"{op.type_name}: unknown fields {sorted(unknown)!r}")
    refs = mapping.refs
    values = {f: from_storage(v, ref=f in refs) for f, v in op.fields.items()}
    try:
        return cls(dat_id=op.dat_id, dat_version=op.dat_version, **values)
    except TypeError as exc:
        raise DocumentError(f"{op.type_name}: {exc}") from None


# --- the wire format -----------------------------------------------------------------------


def _encode_values(values: Mapping[str, Any], what: str) -> dict[str, Any]:
    out = {}
    for name, value in values.items():
        try:
            out[name] = encode_value(value)
        except TypeError as exc:
            raise DocumentError(f"{what} {name!r}: {exc}") from None
    return out


def _encode_op(op: Op) -> dict[str, Any]:
    match op:
        case Write():
            doc: dict[str, Any] = {
                "op": op.op,
                "type": op.type_name,
                "dat_id": str(op.dat_id),
                "fields": _encode_values(op.fields, f"{op.type_name} field"),
            }
        case Delete():
            doc = {"op": "delete", "type": op.type_name, "dat_id": str(op.dat_id)}
        case Restore():
            return {"op": "restore", "type": op.type_name, "dat_id": str(op.dat_id)}
        case Execute():
            doc = {"op": "execute", "store": op.store, "statement": op.statement}
            if isinstance(op.params, dict):
                doc["params"] = _encode_values(op.params, "parameter")
            elif op.params is not None:
                named = {str(i): v for i, v in enumerate(op.params)}
                doc["params"] = list(_encode_values(named, "parameter").values())
            return doc
    if op.dat_version is not None:
        doc["dat_version"] = op.dat_version
    return doc


_SHAPES: dict[str, tuple[set[str], set[str]]] = {
    "add": ({"type", "dat_id", "fields"}, set()),
    "update": ({"type", "dat_id", "fields"}, {"dat_version"}),
    "save": ({"type", "dat_id", "fields"}, {"dat_version"}),
    "delete": ({"type", "dat_id"}, {"dat_version"}),
    "restore": ({"type", "dat_id"}, set()),
    "execute": ({"store", "statement"}, {"params"}),
}


def _keys(
    doc: dict[str, Any],
    what: str,
    required: set[str],
    optional: frozenset[str] | set[str] = frozenset(),
) -> None:
    missing = required - set(doc)
    if missing:
        raise DocumentError(f"{what} lacks {sorted(missing)!r}")
    unknown = set(doc) - required - optional
    if unknown:
        raise DocumentError(f"{what} has unknown keys {sorted(unknown)!r}")


def _decode_op(i: int, doc: Any) -> Op:  # noqa: ANN401 - JSON value
    what = f"op {i}"
    if not isinstance(doc, dict):
        raise DocumentError(f"{what} is not an object")
    kind = doc.get("op")
    if kind not in _SHAPES:
        raise DocumentError(f"{what}: unknown op {kind!r}")
    required, optional = _SHAPES[kind]
    _keys(doc, f"{what} ({kind})", required | {"op"}, optional)
    if kind == "execute":
        return Execute(
            _text(doc["store"], f"{what}: store"),
            _text(doc["statement"], f"{what}: statement", empty=True),
            _params(doc.get("params"), what),
        )
    type_name = _text(doc["type"], f"{what}: type")
    dat_id = _uuid(doc["dat_id"], what)
    version = _version(doc.get("dat_version"), what)
    if kind == "delete":
        return Delete(type_name, dat_id, version)
    if kind == "restore":
        return Restore(type_name, dat_id)
    fields = doc["fields"]
    if not isinstance(fields, dict):
        raise DocumentError(f"{what}: fields must be an object")
    return Write(kind, type_name, dat_id, _values(fields, what), version)


def _text(value: Any, what: str, *, empty: bool = False) -> str:  # noqa: ANN401 - JSON value
    if not isinstance(value, str) or (not value and not empty):
        raise DocumentError(f"{what} must be a non-empty string")
    return value


def _uuid(value: Any, what: str) -> uuid.UUID:  # noqa: ANN401 - JSON value
    try:
        parsed = uuid.UUID(value) if isinstance(value, str) and len(value) == 36 else None
    except ValueError:
        parsed = None
    if parsed is None or str(parsed) != value.lower():
        raise DocumentError(f"{what}: dat_id {value!r} is not a hyphenated UUID")
    return parsed


def _version(value: Any, what: str) -> int | None:  # noqa: ANN401 - JSON value
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value not in _INT64:
        raise DocumentError(f"{what}: dat_version {value!r} is not a 64-bit integer")
    return value


def _value(value: Any, what: str) -> Any:  # noqa: ANN401 - JSON value in, stored value out
    try:
        return decode_value(value)
    except (ValueError, TypeError) as exc:
        raise DocumentError(f"{what}: {exc}") from None


def _values(values: dict[str, Any], what: str) -> dict[str, Any]:
    return {name: _value(v, f"{what}, {name!r}") for name, v in values.items()}


def _params(value: Any, what: str) -> list[Any] | dict[str, Any] | None:  # noqa: ANN401 - JSON value
    if value is None:
        return None
    if isinstance(value, list):
        return [_value(v, f"{what}, parameter {i}") for i, v in enumerate(value)]
    if isinstance(value, dict):
        return _values(value, what)
    raise DocumentError(f"{what}: params must be null, a list or an object")
