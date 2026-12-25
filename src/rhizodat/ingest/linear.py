"""A logistic regression kept as plain JSON: the classifiers rhizodat ships.

The optional models of :mod:`rhizodat.ingest` (semantic column types, the
relationship ranker) are linear: a weight per standardised feature and class.
Their weights ship as JSON and predict with the standard library alone, the
same answer on every platform; fitting one needs scikit-learn (an extra). A
model keeps its name and version (a hint's or a score's source), the feature
names it was trained on (a file for other features is refused) and a sha256 of
its training data.
"""

import hashlib
import json
import math
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass
from statistics import fmean, pstdev
from typing import Any

__all__ = ["LinearModel", "fingerprint", "fit"]


@dataclass(frozen=True, slots=True)
class LinearModel:
    name: str
    version: str
    classes: tuple[str, ...]
    mean: tuple[float, ...]
    scale: tuple[float, ...]
    coef: tuple[tuple[float, ...], ...]
    """One row per class; a two-class model has one row, for ``classes[1]``."""
    intercept: tuple[float, ...]
    trained_on: str
    """A sha256 of the training data."""
    features: tuple[str, ...]

    @property
    def source(self) -> str:
        return f"{self.name}@{self.version}"

    def standardised(self, row: Sequence[float]) -> list[float]:
        return [(v - m) / s for v, m, s in zip(row, self.mean, self.scale, strict=True)]

    def scores(self, row: Sequence[float]) -> list[float]:
        x = self.standardised(row)
        return [
            b + sum(w * v for w, v in zip(weights, x, strict=True))
            for weights, b in zip(self.coef, self.intercept, strict=True)
        ]

    def probabilities(self, row: Sequence[float]) -> dict[str, float]:
        """Each class's probability for one row of features."""
        scores = self.scores(row)
        if len(self.classes) == 2 and len(scores) == 1:
            p = 1 / (1 + math.exp(-scores[0]))
            return {self.classes[0]: 1 - p, self.classes[1]: p}
        top = max(scores)
        exps = [math.exp(s - top) for s in scores]
        total = sum(exps)
        return {c: e / total for c, e in zip(self.classes, exps, strict=True)}

    def contributions(self, row: Sequence[float], cls: str) -> dict[str, float]:
        """How much each feature pushed ``cls``'s score (weight x standardised value)."""
        index = 0 if len(self.coef) == 1 else self.classes.index(cls)
        sign = -1.0 if len(self.coef) == 1 and cls == self.classes[0] else 1.0
        x = self.standardised(row)
        return {
            name: sign * w * v
            for name, w, v in zip(self.features, self.coef[index], x, strict=True)
        }

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=1) + "\n"

    @classmethod
    def from_json(cls, text: str, features: Sequence[str]) -> "LinearModel":
        """A model from its JSON, refused unless trained on ``features``."""
        raw: dict[str, Any] = json.loads(text)
        if tuple(raw["features"]) != tuple(features):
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


def fingerprint(items: Iterable[object]) -> str:
    """A sha256 of training data, item by item as JSON."""
    digest = hashlib.sha256()
    for item in items:
        digest.update(json.dumps(item, ensure_ascii=False, default=str).encode())
    return digest.hexdigest()


def fit(
    rows: Sequence[Sequence[float]],
    labels: Sequence[str],
    *,
    features: Sequence[str],
    name: str,
    version: str,
    trained_on: str,
) -> LinearModel:
    """A logistic regression fitted to ``rows``. Needs scikit-learn."""
    from sklearn.linear_model import LogisticRegression

    width = len(features)
    mean = [fmean(r[j] for r in rows) for j in range(width)]
    scale = [pstdev(r[j] for r in rows) or 1.0 for j in range(width)]
    x = [[(v - m) / s for v, m, s in zip(r, mean, scale, strict=True)] for r in rows]
    fitted = LogisticRegression(max_iter=5000).fit(x, list(labels))
    return LinearModel(
        name=name,
        version=version,
        classes=tuple(str(c) for c in fitted.classes_),
        mean=tuple(round(v, 12) for v in mean),
        scale=tuple(round(v, 12) for v in scale),
        coef=tuple(tuple(round(float(w), 12) for w in row) for row in fitted.coef_),
        intercept=tuple(round(float(b), 12) for b in fitted.intercept_),
        trained_on=trained_on,
        features=tuple(features),
    )
