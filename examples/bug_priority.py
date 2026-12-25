"""Recipe: suggest a bug's priority from its title (TF-IDF + logistic regression).

A tracker's triage sets each new bug's priority; a model trained on past bugs
can suggest one at report time. It may only learn from the title as reported:
triage later edits the titles of urgent bugs ("URGENT: ..."), so the latest
titles carry the answer. Read ``known_at`` the report, the model is measured as
it will run; read latest, it looks better than it is. Needs scikit-learn.
"""

import random
from datetime import UTC, datetime

from _stores import PG
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import f1_score
from sklearn.pipeline import Pipeline, make_pipeline

from rhizodat import Rhizodat, entity

WHAT = {
    "high": ["crashes", "loses data", "corrupts the file", "leaks the password", "is down"],
    "medium": ["shows the wrong total", "is slow", "times out", "ignores the filter"],
    "low": ["has a typo", "is misaligned", "uses the wrong icon", "has a grey border"],
}
WHERE = ["checkout", "login", "search", "export", "dashboard", "invoice", "settings", "upload"]


@entity(stores={"pg": ["title", "priority"]}, name="recipes.Bug")
class Bug:
    title: str
    priority: str


rng = random.Random(11)
with Rhizodat(stores={"pg": PG}) as dat:
    bugs = dat.repository(Bug)
    reported = []
    for _ in range(400):
        priority = rng.choice(["high", "medium", "medium", "low", "low"])
        said = priority if rng.random() < 0.8 else rng.choice(list(WHAT))  # reporters vary
        bug = Bug(title=f"{rng.choice(WHERE)} {rng.choice(WHAT[said])}", priority=priority)
        bugs.add(bug)
        reported.append(bug.dat_id)
    triaged_at = datetime.now(UTC)

    for dat_id in reported:  # later, triage marks the urgent ones in the title
        bug = bugs.get(dat_id)
        assert bug is not None
        if bug.priority == "high":
            bug.title = f"URGENT: {bug.title}"
            bugs.update(bug)

    def rows(known_at: datetime | None) -> tuple[list[str], list[str]]:
        found = [bugs.get(dat_id, known_at=known_at) for dat_id in reported]
        return [b.title for b in found if b], [b.priority for b in found if b]

    (pit_x, y), (late_x, _) = rows(triaged_at), rows(None)
    train, test = slice(0, 300), slice(300, 400)

    def model() -> Pipeline:
        return make_pipeline(TfidfVectorizer(ngram_range=(1, 2)), LogisticRegression(max_iter=1000))

    def f1(fitted: Pipeline, x: list[str]) -> float:
        return float(f1_score(y[test], fitted.predict(x[test]), average="macro"))

    majority = max(set(y[train]), key=y[train].count)
    baseline = f1_score(y[test], [majority] * len(y[test]), average="macro")
    honest = model().fit(pit_x[train], y[train])
    leaked = model().fit(late_x[train], y[train])
    print(f"{len(reported)} bugs; macro-F1 on the last 100")
    print(f"always {majority}: {baseline:.2f}")
    print(f"titles as reported: {f1(honest, pit_x):.2f}")
    print(f"latest titles: {f1(leaked, late_x):.2f} offline, {f1(leaked, pit_x):.2f} at triage")
