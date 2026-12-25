"""Point-in-time training data: features as known at the decision, labels from later.

Will a closed bug be reopened? The decision is made when the bug is closed, so a
model may only see what was known then. Bugs that were reopened are triaged
again and escalated to high severity, so the latest versions leak the label:
a model trained and evaluated on them looks far better offline than it can be
when it runs at close time. Reading the features ``known_at`` the decision gives
the honest number.
"""

import random
import uuid
from collections import Counter
from datetime import UTC, datetime

from _stores import PG

from rhizodat import Rhizodat, entity


@entity(stores={"pg": ["title", "severity", "status"]}, name="bt.Bug")
class Bug:
    title: str
    severity: str
    status: str


def fit(rows: list[tuple[str, bool]]) -> dict[str, bool]:
    """The simplest model: for each severity, the label most training bugs had."""
    votes: dict[str, Counter[bool]] = {}
    for severity, reopened in rows:
        votes.setdefault(severity, Counter())[reopened] += 1
    return {severity: c[True] > c[False] for severity, c in votes.items()}


def accuracy(model: dict[str, bool], rows: list[tuple[str, bool]]) -> float:
    return sum(model.get(severity, False) == reopened for severity, reopened in rows) / len(rows)


rng = random.Random(7)
with Rhizodat(stores={"pg": PG}) as dat:
    bugs = dat.repository(Bug)
    ids = []
    for n in range(200):
        bug = Bug(title=f"bug {n}", severity="high" if rng.random() < 0.3 else "low", status="open")
        bugs.add(bug)
        bug.status = "closed"
        bugs.update(bug)
        ids.append(bug.dat_id)
    closed_at = datetime.now(UTC)  # the decision: will it come back?

    # later: some bugs come back, and triage escalates every one that does
    for dat_id in ids:
        bug = bugs.get(dat_id)
        assert bug is not None
        if rng.random() < (0.7 if bug.severity == "high" else 0.2):
            bug.status, bug.severity = "reopened", "high"
            bugs.update(bug)

    def label(dat_id: uuid.UUID) -> bool:
        return any(v.status == "reopened" for v in bugs.history(dat_id))

    def features(known_at: datetime | None) -> list[tuple[str, bool]]:
        rows = []
        for dat_id in ids:
            bug = bugs.get(dat_id, known_at=known_at)
            assert bug is not None
            rows.append((bug.severity, label(dat_id)))
        return rows

    point_in_time, latest = features(closed_at), features(None)
    train, test = slice(0, 100), slice(100, 200)
    honest = accuracy(fit(point_in_time[train]), point_in_time[test])
    leaked = accuracy(fit(latest[train]), latest[test])
    deployed = accuracy(fit(latest[train]), point_in_time[test])

    print(f"{len(ids)} bugs, {sum(r for _, r in latest)} reopened")
    print(f"point-in-time features: accuracy {honest:.2f}")
    print(f"latest versions: accuracy {leaked:.2f} offline, {deployed:.2f} at close time")
