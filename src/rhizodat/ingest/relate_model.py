"""An optional ranker for inferred relationships: names and values together.

The rule in :mod:`rhizodat.ingest.relate` accepts a reference when a column is
named after a table (``customer_id`` → ``customers``) and 95 % of its values are
that table's keys. It misses references named after a role (``owner``,
``assignee`` → ``people``) or a relation (``parent`` → its own table), and one
threshold fits no table size. This ranker scores every column whose values meet
a table's keys, from features of the names and the values (coverage, how much
of the target it reaches, whether the values look like quantities), and says
which features drove each score. A person still decides: the scores are a
report, and the rule stays the default.

The model is a logistic regression shipped as JSON weights
(:mod:`rhizodat.ingest.linear`), so scoring needs nothing beyond the standard
library. Training (:func:`train`, ``python -m rhizodat.ingest.relate_model``)
needs the ``relate-ml`` extra and learns from synthetic schemas with known
references (:func:`labelled_schemas`).
"""

import math
import random
import re
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from rhizodat.ingest.linear import LinearModel, fingerprint, fit
from rhizodat.ingest.relate import (
    Relationship,
    Table,
    _match_value,
    infer_relationships,
    singular,
)

__all__ = [
    "FEATURES",
    "Ranked",
    "RelationshipModel",
    "candidates",
    "evaluate",
    "features",
    "labelled_schemas",
    "load_model",
    "rank_relationships",
    "rule_relationships",
    "train",
]

BUNDLED = Path(__file__).with_name("relate_model.json")
MIN_SCORE = 0.5
"""The score from which the ranker proposes a relationship."""

ROLES = frozenset(
    {
        "owner", "assignee", "reporter", "author", "creator", "created_by", "updated_by",
        "approver", "reviewer", "requester", "lead", "member", "user", "person", "contact",
        "agent", "sender", "recipient", "buyer", "seller", "responsible", "handler",
    }
)  # fmt: skip
"""Column names that refer to a person by the part they play."""

PEOPLE = frozenset(
    {"people", "persons", "users", "employees", "staff", "members", "contacts", "agents"}
)
"""Table names of people."""

RELATIONS = frozenset(
    {
        "parent", "manager", "boss", "supervisor", "reports_to", "predecessor", "successor",
        "previous", "next", "root", "duplicate_of", "merged_into", "replaces", "replaced_by",
    }
)  # fmt: skip
"""Column names that refer to another row of the same table."""

QUANTITIES = frozenset(
    {
        "qty", "quantity", "count", "votes", "score", "rating", "year", "age", "amount",
        "total", "price", "cost", "size", "weight", "level", "priority", "severity", "rank",
        "number", "num", "points", "stars", "days", "hours", "minutes", "views", "likes",
    }
)  # fmt: skip
"""Column names of measures and counts: their values fall among small ids by chance."""

_SUFFIX = re.compile(r"(_id|_ref|_key|_code|id)$", re.IGNORECASE)

FEATURES: tuple[str, ...] = (
    "name_trigrams",
    "name_exact",
    "name_contains",
    "id_suffix",
    "role_names_people",
    "relation_names_self",
    "self_reference",
    "quantity_name",
    "coverage",
    "target_reach",
    "distinct_share",
    "target_size",
    "missing_share",
    "integer_values",
    "small_values",
    "value_jaccard",
    "mean_ratio",
    "spread_ratio",
    "key_is_text",
)


def _stem(column: str) -> str:
    snake = re.sub(r"(?<=[a-z0-9])([A-Z])", r"_\1", column).lower()
    return _SUFFIX.sub("", snake).strip("_") or snake


def _last_word(name: str) -> str:
    """``crm_people`` → ``people``: exports often prefix their tables."""
    words = [w for w in re.split(r"[^a-z0-9]+", name.lower()) if w]
    return words[-1] if words else name.lower()


def _trigrams(text: str) -> set[str]:
    padded = f"  {text} "
    return {padded[i : i + 3] for i in range(len(padded) - 2)}


def candidates(tables: Mapping[str, Table]) -> list[Relationship]:
    """Every column (a table's key aside) whose values meet another table's keys,
    with how many matched; none is accepted."""
    keys = _keys(tables)
    found = []
    for table in tables.values():
        for column in table.columns:
            if column == table.key:
                continue
            present = _present(table, column)
            if not present:
                continue
            for target, target_keys in keys.items():
                matched = sum(1 for v in present if v in target_keys)
                if matched:
                    key = tables[target].key
                    assert key is not None  # only keyed tables are in keys
                    found.append(
                        Relationship(table.name, column, target, key, matched, len(present), False)
                    )
    return found


def _keys(tables: Mapping[str, Table]) -> dict[str, set[str]]:
    return {
        name: {k for k in (_match_value(row[t.key]) for row in t.rows) if k is not None}
        for name, t in tables.items()
        if t.key is not None
    }


def _present(table: Table, column: str) -> list[str]:
    return [v for v in (_match_value(row.get(column)) for row in table.rows) if v is not None]


def _ints(values: Iterable[str]) -> list[int]:
    out = []
    for v in values:
        try:
            out.append(int(v))
        except ValueError:
            return []
    return out


def features(tables: Mapping[str, Table], candidate: Relationship) -> list[float]:
    """The features of one candidate, in :data:`FEATURES` order."""
    table, target = tables[candidate.table], tables[candidate.target]
    stem, noun = _stem(candidate.column), singular(candidate.target)
    present = _present(table, candidate.column)
    distinct = set(present)
    keys = {k for k in (_match_value(row[candidate.key]) for row in target.rows) if k is not None}
    ints, key_ints = _ints(present), _ints(keys)
    a, b = _trigrams(stem), _trigrams(noun)
    self_ref = candidate.table == candidate.target
    mean_ratio = spread_ratio = 0.0
    if ints and key_ints:
        mean_ratio = min(sum(ints) / len(ints) / (sum(key_ints) / len(key_ints) or 1), 4.0)
        spread = max(key_ints) - min(key_ints) or 1
        spread_ratio = min((max(ints) - min(ints)) / spread, 4.0)
    return [
        len(a & b) / len(a | b),
        float(stem in (noun, candidate.target.lower())),
        float(len(stem) >= 3 and (noun in stem or stem in noun)),
        float(_SUFFIX.search(candidate.column) is not None),
        float(stem in ROLES and _last_word(candidate.target) in PEOPLE),
        float(stem in RELATIONS and self_ref),
        float(self_ref),
        float(_last_word(stem) in QUANTITIES),
        candidate.matched / candidate.total if candidate.total else 0.0,
        len(distinct & keys) / len(keys) if keys else 0.0,
        len(distinct) / len(present) if present else 0.0,
        math.log10(len(keys) + 1) / 6,
        1 - len(present) / len(table.rows) if table.rows else 0.0,
        float(bool(ints)),
        float(bool(ints) and max(ints) <= 10),
        len(distinct & keys) / len(distinct | keys) if distinct | keys else 0.0,
        mean_ratio,
        spread_ratio,
        float(not key_ints),
    ]


@dataclass(frozen=True, slots=True)
class Ranked:
    """A candidate relationship with the ranker's score and what drove it."""

    relationship: Relationship
    """``accepted`` when the score reached the threshold."""
    score: float
    drivers: tuple[tuple[str, float], ...]
    """The three features that pushed the score most, with how much (in log-odds; a
    negative push lowers it). A missing trait pushes too: a column not named like a
    quantity is a little more likely to be a reference."""
    source: str
    """The model that scored it."""

    @property
    def table(self) -> str:
        return self.relationship.table

    @property
    def column(self) -> str:
        return self.relationship.column

    @property
    def target(self) -> str:
        return self.relationship.target

    @property
    def accepted(self) -> bool:
        return self.relationship.accepted


@dataclass(frozen=True, slots=True)
class RelationshipModel:
    linear: LinearModel

    @property
    def source(self) -> str:
        return self.linear.source

    def score(self, tables: Mapping[str, Table], candidate: Relationship) -> Ranked:
        row = features(tables, candidate)
        p = self.linear.probabilities(row)["yes"]
        pushes = self.linear.contributions(row, "yes")
        drivers = sorted(pushes.items(), key=lambda kv: -abs(kv[1]))[:3]
        return Ranked(
            replace(candidate, accepted=p >= MIN_SCORE),
            round(p, 4),
            tuple((name, round(v, 3)) for name, v in drivers),
            self.source,
        )

    def to_json(self) -> str:
        return self.linear.to_json()

    @classmethod
    def from_json(cls, text: str) -> "RelationshipModel":
        return cls(LinearModel.from_json(text, FEATURES))


def load_model(path: str | Path | None = None) -> RelationshipModel:
    """The model at ``path``, else the one shipped with rhizodat."""
    return RelationshipModel.from_json(Path(path or BUNDLED).read_text())


def rank_relationships(
    tables: Mapping[str, Table], model: RelationshipModel, *, min_score: float = MIN_SCORE
) -> list[Ranked]:
    """Every candidate scored, best first; accepted from ``min_score``, and only for
    the best target of its column (a column refers to one table: ids 1..n of two
    tables overlap)."""
    scored = sorted(
        (model.score(tables, c) for c in candidates(tables)),
        key=lambda r: (-r.score, r.table, r.column, r.target),
    )
    ranked, seen = [], set()
    for r in scored:
        accepted = r.score >= min_score and (r.table, r.column) not in seen
        seen.add((r.table, r.column))
        ranked.append(replace(r, relationship=replace(r.relationship, accepted=accepted)))
    return ranked


def rule_relationships(tables: Mapping[str, Table]) -> list[Relationship]:
    """The rule's relationships (the default), for comparison."""
    return infer_relationships(tables)


# --- labelled schemas, training, evaluation (the relate-ml extra) --------------------------

Labelled = tuple[dict[str, Table], set[tuple[str, str, str]]]
"""Tables and their true references, ``(table, column, target)``."""

_ENTITIES = (
    "people", "users", "employees", "customers", "products", "orders", "projects", "teams",
    "warehouses", "accounts", "categories", "tickets", "invoices", "suppliers", "stores",
)  # fmt: skip


def _key_values(rng: random.Random, name: str, size: int, style: str) -> list[Any]:
    if style == "code":
        prefix = name[:2].upper()
        return [f"{prefix}{i:05}" for i in range(1, size + 1)]
    if style == "uuid":
        return [str(uuid.UUID(int=rng.getrandbits(128), version=4)) for _ in range(size)]
    start = rng.choice((1, 1, 1, 100, 1000))
    return list(range(start, start + size))


def _orphan(rng: random.Random, keys: Sequence[Any], style: str) -> Any:  # noqa: ANN401
    """A value of the keys' kind that is not among them (a row deleted since)."""
    if style == "code":
        return f"XX{rng.randint(0, 99_999):05}"
    if style == "uuid":
        return str(uuid.UUID(int=rng.getrandbits(128), version=4))
    return max(keys) + rng.randint(1, 10_000)


def _reference_name(rng: random.Random, target: str, self_ref: bool) -> str:
    noun = singular(target)
    styles = [f"{noun}_id", f"{noun}_id", noun, f"{noun}_ref", f"{noun}Id", f"primary_{noun}"]
    suffix = ("", "", "_id", "Id", "_ref")  # owner, owner_id, ownerId ...
    if target in PEOPLE:
        styles += [rng.choice(sorted(ROLES)) + rng.choice(suffix) for _ in range(4)]
    if self_ref:
        styles += [rng.choice(sorted(RELATIONS)) + rng.choice(suffix) for _ in range(4)]
    if rng.random() < 0.05:
        return rng.choice(("ref", "link", "fk1", "target"))
    return rng.choice(styles)


def labelled_schemas(seed: int, n: int = 240) -> list[Labelled]:
    """``n`` synthetic schemas with known references: misnamed ones, orphans,
    missing values, and quantity columns whose values fall among the keys."""
    rng = random.Random(seed)
    schemas: list[Labelled] = []
    for _ in range(n):
        names = rng.sample(_ENTITIES, rng.randint(2, 5))
        sizes = {t: rng.choice((5, 12, 30, 80, 200)) for t in names}
        styles = {t: rng.choice(("int", "int", "int", "code", "uuid")) for t in names}
        keys = {t: _key_values(rng, t, sizes[t], styles[t]) for t in names}
        key_names = {t: rng.choice(("id", f"{singular(t)}_id")) for t in names}
        columns = {t: [key_names[t], "name"] for t in names}
        values: dict[str, dict[str, list[Any]]] = {
            t: {key_names[t]: keys[t], "name": [f"{t[:3]}-{i}" for i in range(sizes[t])]}
            for t in names
        }
        for t in names:  # distractors: numbers that may fall among another table's ids
            for column, low, high in rng.sample(
                [
                    ("qty", 1, 5),
                    ("votes", 0, 40),
                    ("score", 0, 100),
                    ("year", 1990, 2026),
                    ("priority", 1, 4),
                    ("severity", 1, 5),
                    ("rating", 1, 5),
                    ("views", 0, 300),
                    ("total", 1, 999),
                ],
                2,
            ):
                columns[t].append(column)
                values[t][column] = [rng.randint(low, high) for _ in range(sizes[t])]
        truth: set[tuple[str, str, str]] = set()
        for i, t in enumerate(names):
            for _ in range(rng.randint(0, 3)):
                pool = names[:i] or names
                target = t if rng.random() < 0.15 else rng.choice(pool)
                column = _reference_name(rng, target, target == t)
                if column in columns[t]:
                    continue
                orphans = rng.choice((0.0, 0.0, 0.03, 0.12))
                missing = rng.choice((0.0, 0.0, 0.05, 0.25))
                column_values: list[Any] = []
                for _ in range(sizes[t]):
                    r = rng.random()
                    if r < missing:
                        column_values.append(None)
                    elif r < missing + orphans:
                        column_values.append(_orphan(rng, keys[target], styles[target]))
                    else:
                        column_values.append(rng.choice(keys[target]))
                columns[t].append(column)
                values[t][column] = column_values
                truth.add((t, column, target))
        tables = {
            t: Table(
                t,
                key_names[t],
                tuple(columns[t]),
                [{c: values[t][c][r] for c in columns[t]} for r in range(sizes[t])],
            )
            for t in names
        }
        schemas.append((tables, truth))
    return schemas


def train(
    schemas: Sequence[Labelled], *, name: str = "rhizodat-relate", version: str = "1"
) -> RelationshipModel:
    """A ranker fitted to ``schemas``. Needs scikit-learn (the ``relate-ml`` extra)."""
    rows, labels = [], []
    for tables, truth in schemas:
        for c in candidates(tables):
            rows.append(features(tables, c))
            labels.append("yes" if (c.table, c.column, c.target) in truth else "no")
    trained_on = fingerprint(
        [sorted(truth), {t: [list(r.values()) for r in tables[t].rows] for t in sorted(tables)}]
        for tables, truth in schemas
    )
    return RelationshipModel(
        fit(rows, labels, features=FEATURES, name=name, version=version, trained_on=trained_on)
    )


@dataclass(frozen=True, slots=True)
class Score:
    precision: float
    """Of the relationships accepted, the share that are true."""
    recall: float
    """Of the true relationships, the share accepted."""


def evaluate(
    propose: Callable[[dict[str, Table]], Iterable[Any]], schemas: Sequence[Labelled]
) -> Score:
    """Score a way of proposing relationships (the rule, the ranker) on ``schemas``."""
    proposed = right = true = 0
    for tables, truth in schemas:
        accepted = {(r.table, r.column, r.target) for r in propose(tables) if r.accepted}
        proposed += len(accepted)
        right += len(accepted & truth)
        true += len(truth)
    return Score(
        precision=round(right / proposed, 4) if proposed else 0.0,
        recall=round(right / true, 4) if true else 0.0,
    )


TRAIN_SEED, EVAL_SEED = 1, 2


def main(argv: Sequence[str] | None = None) -> int:
    """Train the shipped ranker and print how it compares with the rule."""
    import argparse

    parser = argparse.ArgumentParser(prog="python -m rhizodat.ingest.relate_model")
    parser.add_argument("--out", type=Path, default=BUNDLED)
    args = parser.parse_args(argv)
    model = train(labelled_schemas(TRAIN_SEED))
    args.out.write_text(model.to_json())
    held_out = labelled_schemas(EVAL_SEED)
    print(f"rule: {evaluate(rule_relationships, held_out)}")
    print(f"{model.source}: {evaluate(lambda t: rank_relationships(t, model), held_out)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
