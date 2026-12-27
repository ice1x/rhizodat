"""Recipe: the risk that a task slips, from its place in the blocked-by graph.

A team plans a sprint: each task may be blocked by earlier ones, and some have
already bounced between "todo" and "doing". Tasks deep in a chain of blockers,
with many blockers or much churn, slip more often. Gradient boosting
(scikit-learn) learns that from the graph as it stood when the sprint was
planned: the chain's depth, the number of blockers, the status changes so far.
Once tasks slip, re-planning adds blockers to them, so the latest graph knows
the answer; read ``known_at`` the planning, the score is the one the model will
have.
"""

import math
import random
import uuid
from datetime import UTC, datetime
from functools import cache

from _stores import PG
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.metrics import roc_auc_score

from rhizodat import Rhizodat, entity


@entity(stores={"pg": ["title", "status", "blocked_by"]}, name="recipes.Task")
class Task:
    title: str
    status: str
    blocked_by: str
    """The ids of the blocking tasks, comma-separated."""


rng = random.Random(3)
with Rhizodat(stores={"pg": PG}) as dat:
    tasks = dat.repository(Task)
    ids: list[uuid.UUID] = []
    for n in range(240):
        blockers = rng.sample(ids[-30:], min(len(ids[-30:]), rng.choice([0, 0, 1, 1, 2, 3])))
        task = Task(title=f"task {n}", status="todo", blocked_by=",".join(map(str, blockers)))
        tasks.add(task)
        for _ in range(rng.choice([0, 0, 0, 1, 2])):  # churn before the sprint starts
            task.status = "doing"
            tasks.update(task)
            task.status = "todo"
            tasks.update(task)
        ids.append(task.dat_id)
    planned_at = datetime.now(UTC)

    def graph(known_at: datetime | None) -> dict[uuid.UUID, list[uuid.UUID]]:
        found = {i: tasks.get(i, known_at=known_at) for i in ids}
        return {
            i: [uuid.UUID(b) for b in t.blocked_by.split(",") if b] for i, t in found.items() if t
        }

    def features(known_at: datetime | None) -> list[list[float]]:
        blocked = graph(known_at)

        @cache
        def depth(i: uuid.UUID) -> int:
            return 1 + max((depth(b) for b in blocked[i]), default=0)

        cut = known_at or datetime.max.replace(tzinfo=UTC)
        churn = {  # how often it went to "doing" and back, as recorded by then
            i: sum(1 for v in tasks.history(i) if v.status == "doing" and v.dat_updated_at <= cut)
            for i in ids
        }
        return [[depth(i), len(blocked[i]), churn[i]] for i in ids]

    at_plan = features(planned_at)
    slipped = []
    for chain, blockers, churn in at_plan:
        risk = 1 / (1 + math.exp(-(0.9 * chain + 0.6 * blockers + 0.8 * churn - 4)))
        slipped.append(rng.random() < risk)

    for n, (i, late) in enumerate(zip(ids, slipped, strict=True)):  # re-planning
        task = tasks.get(i)
        assert task is not None
        task.status = "late" if late else "done"
        if late and n >= 2:  # the slipped task now waits on two more earlier ones
            extra = [str(b) for b in rng.sample(ids[:n], 2)]
            task.blocked_by = ",".join(filter(None, [task.blocked_by, *extra]))
        tasks.update(task)

    latest = features(None)
    train, test = slice(0, 160), slice(160, 240)

    def score(x_train: list[list[float]], x_test: list[list[float]]) -> str:
        model = GradientBoostingClassifier(random_state=0).fit(x_train, slipped[train])
        auc = roc_auc_score(slipped[test], model.predict_proba(x_test)[:, 1])
        right = sum(p == y for p, y in zip(model.predict(x_test), slipped[test], strict=True))
        return f"ROC AUC {auc:.2f}, accuracy {right / len(x_test):.2f}"

    print(f"{len(ids)} tasks, {sum(slipped)} slipped; scored on the last 80")
    print(f"graph as planned: {score(at_plan[train], at_plan[test])}")
    print(f"latest graph, offline: {score(latest[train], latest[test])}")
    print(f"latest graph, at planning: {score(latest[train], at_plan[test])}")
