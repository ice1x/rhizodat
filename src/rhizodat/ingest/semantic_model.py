"""An optional classifier for semantic column types, next to the rules.

The rules in :mod:`rhizodat.ingest.semantic` name a column when 90 % of its
values match one pattern. Real columns are messier: national phone numbers
written as bare digits, a share of junk, mixed formats. This model looks at
statistics of the values (lengths, character classes, distinct share) and at
how often each rule matches, and says which kind the column most likely holds.

The model is a multinomial logistic regression whose weights ship as JSON
(:func:`load_model`), so predicting needs nothing beyond the standard library
and stays deterministic. Training (:func:`train`, ``python -m
rhizodat.ingest.semantic_model``) needs the ``semantic-ml`` extra
(scikit-learn and faker): it learns from synthetic columns
(:func:`labelled_columns`) and records what it was trained on. A hint from the
model names the model and its version as its source.
"""

import hashlib
import json
import math
import random
import string
from collections.abc import Callable, Iterable, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from statistics import fmean, pstdev
from typing import Any, get_args

from rhizodat.ingest.semantic import (
    _RULES,
    MIN_CONFIDENCE,
    MIN_VALUES,
    PERSONAL,
    SemanticHint,
    SemanticKind,
    detect,
)

__all__ = [
    "FEATURES",
    "NONE",
    "SemanticModel",
    "evaluate",
    "features",
    "labelled_columns",
    "load_model",
    "train",
]

NONE = "none"
"""The class of a column that holds none of the kinds."""

_KINDS: dict[str, SemanticKind] = {k: k for k in get_args(SemanticKind)}

BUNDLED = Path(__file__).with_name("semantic_model.json")

_PUNCT = set(string.punctuation)

FEATURES: tuple[str, ...] = (
    "length_mean",
    "length_std",
    "length_min",
    "length_max",
    "distinct_share",
    "digit_share",
    "alpha_share",
    "upper_share",
    "lower_share",
    "space_share",
    "punct_share",
    "has_at",
    "starts_plus",
    "starts_zero",
    "has_dash",
    "has_paren",
    "all_digits",
    *(f"rule_{kind}" for kind, _ in _RULES),
)


def _texts(values: Iterable[object]) -> list[str]:
    return [v.strip() for v in values if isinstance(v, str) and v.strip()]


def features(texts: Sequence[str]) -> list[float]:
    """The statistics of a column's non-empty values, in :data:`FEATURES` order."""
    lengths = [len(t) for t in texts]
    chars = "".join(texts)
    total = max(len(chars), 1)
    n = len(texts)

    def share(test: Callable[[str], bool]) -> float:
        return sum(1 for t in texts if test(t)) / n

    def chars_share(test: Callable[[str], bool]) -> float:
        return sum(1 for ch in chars if test(ch)) / total

    return [
        fmean(lengths) / 50,
        pstdev(lengths) / 50,
        min(lengths) / 50,
        max(lengths) / 50,
        len(set(texts)) / n,
        chars_share(str.isdigit),
        chars_share(str.isalpha),
        chars_share(str.isupper),
        chars_share(str.islower),
        chars_share(str.isspace),
        chars_share(lambda ch: ch in _PUNCT),
        share(lambda t: "@" in t),
        share(lambda t: t.startswith("+")),
        share(lambda t: t.startswith("0")),
        share(lambda t: "-" in t),
        share(lambda t: "(" in t),
        share(str.isdigit),
        *(share(rule) for _, rule in _RULES),
    ]


@dataclass(frozen=True, slots=True)
class SemanticModel:
    """A trained classifier: its weights, and what it was trained on."""

    name: str
    version: str
    classes: tuple[str, ...]
    mean: tuple[float, ...]
    scale: tuple[float, ...]
    coef: tuple[tuple[float, ...], ...]
    intercept: tuple[float, ...]
    trained_on: str
    """A sha256 of the training columns."""
    features: tuple[str, ...] = FEATURES

    @property
    def source(self) -> str:
        return f"{self.name}@{self.version}"

    def probabilities(self, values: Iterable[object]) -> dict[str, float] | None:
        """Each class's probability for a column; ``None`` with too few values."""
        texts = _texts(values)
        if len(texts) < MIN_VALUES:
            return None
        x = [(f - m) / s for f, m, s in zip(features(texts), self.mean, self.scale, strict=True)]
        scores = [
            b + sum(w * v for w, v in zip(row, x, strict=True))
            for row, b in zip(self.coef, self.intercept, strict=True)
        ]
        top = max(scores)
        exps = [math.exp(s - top) for s in scores]
        total = sum(exps)
        return {c: e / total for c, e in zip(self.classes, exps, strict=True)}

    def predict(self, values: Iterable[object], column: str = "") -> SemanticHint | None:
        """The model's hint for a column: its most likely kind, if confident enough."""
        values = list(values)
        probabilities = self.probabilities(values)
        if probabilities is None:
            return None
        name, p = max(probabilities.items(), key=lambda kv: kv[1])
        kind = _KINDS.get(name)  # None for NONE, or a class this version does not know
        if kind is None or p < MIN_CONFIDENCE:
            return None
        checked = len(_texts(values))
        return SemanticHint(column, kind, round(p, 4), checked, kind in PERSONAL, self.source)

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=1) + "\n"

    @classmethod
    def from_json(cls, text: str) -> "SemanticModel":
        raw: dict[str, Any] = json.loads(text)
        if tuple(raw["features"]) != FEATURES:
            raise ValueError(
                f"the model {raw['name']}@{raw['version']} was trained on other features"
            )
        return cls(
            name=raw["name"],
            version=raw["version"],
            classes=tuple(raw["classes"]),
            mean=tuple(raw["mean"]),
            scale=tuple(raw["scale"]),
            coef=tuple(tuple(r) for r in raw["coef"]),
            intercept=tuple(raw["intercept"]),
            trained_on=raw["trained_on"],
            features=tuple(raw["features"]),
        )


def load_model(path: str | Path | None = None) -> SemanticModel:
    """The model at ``path``, else the one shipped with rhizodat."""
    return SemanticModel.from_json(Path(path or BUNDLED).read_text())


# --- training (the semantic-ml extra) ---------------------------------------------------------

Labelled = tuple[list[str], str]
"""A column's values and its class (a kind, or :data:`NONE`)."""

_LOCALES = ("en_US", "en_GB", "de_DE", "fr_FR", "nl_NL", "it_IT")


def labelled_columns(seed: int, n: int = 600) -> list[Labelled]:
    """``n`` synthetic columns of every kind and of none, with junk and blanks.

    Needs faker (the ``semantic-ml`` extra).
    """
    from faker import Faker

    rng = random.Random(seed)
    fakers = {loc: Faker(loc) for loc in _LOCALES}
    for i, f in enumerate(fakers.values()):
        f.seed_instance(seed * 100 + i)

    def pick() -> Any:  # noqa: ANN401 - a Faker
        return fakers[rng.choice(_LOCALES)]

    makers: dict[str, list[Callable[[], str]]] = {
        "email": [lambda: pick().email(), lambda: pick().company_email()],
        "phone": [lambda: pick().phone_number(), lambda: f"+{pick().msisdn()}"],
        "iban": [lambda: pick().iban()],
        "uuid": [lambda: str(pick().uuid4()), lambda: str(pick().uuid4()).upper()],
        "country_code": [
            lambda: pick().country_code(),
            lambda: pick().country_code(representation="alpha-3"),
        ],
        "currency_code": [lambda: pick().currency_code()],
        NONE: [
            lambda: pick().name(),
            lambda: pick().word(),
            lambda: pick().sentence(),
            lambda: pick().city(),
            lambda: pick().street_address(),
            lambda: pick().company(),
            lambda: pick().date(),
            lambda: str(pick().random_int(1_000, 99_999_999)),
            lambda: pick().sha256()[:16],
            lambda: pick().ean13(),
            lambda: pick().postcode(),
            lambda: pick().url(),
            lambda: pick().user_name(),
            lambda: pick().ipv4(),
            lambda: pick().license_plate(),
            lambda: pick().color_name(),
            lambda: pick().pystr(min_chars=3, max_chars=3).upper(),
        ],
    }
    classes = list(makers)
    junk = makers[NONE]
    columns: list[Labelled] = []
    for k in range(n):
        label = classes[k % len(classes)]
        make = rng.choice(makers[label])
        size = rng.randint(MIN_VALUES * 2, 120)
        noise = rng.choice((0.0, 0.0, 0.03, 0.08)) if label != NONE else 0.0
        values = [rng.choice(junk)() if rng.random() < noise else make() for _ in range(size)]
        values += [""] * rng.randint(0, 5)
        columns.append((values, label))
    return columns


def _fingerprint(columns: Sequence[Labelled]) -> str:
    digest = hashlib.sha256()
    for values, label in columns:
        digest.update(json.dumps([label, values], ensure_ascii=False).encode())
    return digest.hexdigest()


def train(
    columns: Sequence[Labelled], *, name: str = "rhizodat-semantic", version: str = "1"
) -> SemanticModel:
    """A model fitted to ``columns``. Needs scikit-learn (the ``semantic-ml`` extra)."""
    from sklearn.linear_model import LogisticRegression

    rows = [features(_texts(values)) for values, _ in columns]
    labels = [label for _, label in columns]
    width = len(FEATURES)
    mean = [fmean(r[j] for r in rows) for j in range(width)]
    scale = [pstdev(r[j] for r in rows) or 1.0 for j in range(width)]
    x = [[(v - m) / s for v, m, s in zip(r, mean, scale, strict=True)] for r in rows]
    fitted = LogisticRegression(max_iter=5000).fit(x, labels)
    return SemanticModel(
        name=name,
        version=version,
        classes=tuple(str(c) for c in fitted.classes_),
        mean=tuple(round(v, 12) for v in mean),
        scale=tuple(round(v, 12) for v in scale),
        coef=tuple(tuple(round(float(w), 12) for w in row) for row in fitted.coef_),
        intercept=tuple(round(float(b), 12) for b in fitted.intercept_),
        trained_on=_fingerprint(columns),
    )


@dataclass(frozen=True, slots=True)
class Score:
    """How one way of naming columns did on a labelled set."""

    accuracy: float
    """Columns whose class it named right (no hint counts as :data:`NONE`)."""
    precision: float
    """Of the hints it gave, the share that were right."""
    recall: float
    """Of the columns with a kind, the share it named right."""


def evaluate(
    name: Callable[[list[str]], SemanticHint | None], columns: Sequence[Labelled]
) -> Score:
    """Score a way of naming columns (the rules, a model, both) on ``columns``."""
    right = hinted = hinted_right = kinds = kinds_right = 0
    for values, label in columns:
        hint = name(values)
        said = hint.kind if hint is not None else NONE
        right += said == label
        if hint is not None:
            hinted += 1
            hinted_right += said == label
        if label != NONE:
            kinds += 1
            kinds_right += said == label
    return Score(
        accuracy=round(right / len(columns), 4),
        precision=round(hinted_right / hinted, 4) if hinted else 0.0,
        recall=round(kinds_right / kinds, 4) if kinds else 0.0,
    )


def rules_then(model: SemanticModel) -> Callable[[list[str]], SemanticHint | None]:
    """Name a column by the rules, and by ``model`` where the rules say nothing."""

    def name(values: list[str]) -> SemanticHint | None:
        return detect(values) or model.predict(values)

    return name


TRAIN_SEED, EVAL_SEED = 1, 2


def main(argv: Sequence[str] | None = None) -> int:
    """Train the shipped model and print how it compares with the rules."""
    import argparse

    parser = argparse.ArgumentParser(prog="python -m rhizodat.ingest.semantic_model")
    parser.add_argument("--out", type=Path, default=BUNDLED)
    args = parser.parse_args(argv)
    model = train(labelled_columns(TRAIN_SEED))
    args.out.write_text(model.to_json())
    held_out = labelled_columns(EVAL_SEED)
    for label, way in (
        ("rules", detect),
        (model.source, model.predict),
        (f"rules, then {model.source}", rules_then(model)),
    ):
        print(f"{label}: {evaluate(way, held_out)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
