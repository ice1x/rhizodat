"""``rhizodat schema``: write the entity schema file of an application's types."""

import argparse
import importlib
import sys
from pathlib import Path
from typing import Any

from rhizodat.core.mapping import is_entity
from rhizodat.core.schema import SchemaError, schema_of


def add_parser(commands: Any) -> None:  # noqa: ANN401 - argparse's subparsers action
    cmd = commands.add_parser(
        "schema", help="write the entity schema file (for the server) of @entity types"
    )
    cmd.add_argument(
        "types", nargs="+", metavar="MODULE[:CLASS]", help="a type, or every @entity of a module"
    )
    cmd.add_argument(
        "--store",
        action="append",
        default=[],
        metavar="NAME=KIND",
        help="a store's kind: postgres, clickhouse, drevo or iceberg (one per store)",
    )
    cmd.add_argument("--parts-namespace", default="dat", help="Iceberg namespace (default dat)")
    cmd.add_argument("-o", "--output", help="write here instead of standard output")


class _Refused(Exception):
    pass


def _types(spec: str) -> list[type]:
    module_name, _, attr = spec.partition(":")
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise _Refused(f"cannot import {module_name!r}: {exc}") from None
    if attr:
        found = getattr(module, attr, None)
        if not is_entity(found):
            raise _Refused(f"{spec!r} is not an @entity type")
        return [found]
    types = [v for v in vars(module).values() if is_entity(v) and v.__module__ == module.__name__]
    if not types:
        raise _Refused(f"module {module_name!r} declares no @entity types")
    return types


def run(args: argparse.Namespace) -> int:
    try:
        stores: dict[str, str] = {}
        for item in args.store:
            name, sep, kind = item.partition("=")
            if not sep or not name or not kind:
                raise _Refused(f"--store takes NAME=KIND, got {item!r}")
            stores[name] = kind
        types = [t for spec in args.types for t in _types(spec)]
        schema = schema_of(types, stores, parts_namespace=args.parts_namespace)
    except (_Refused, SchemaError) as exc:
        print(f"rhizodat schema: {exc}", file=sys.stderr)
        return 2
    if args.output:
        Path(args.output).write_bytes(schema.encode())
    else:
        sys.stdout.write(schema.encode().decode())
    return 0
