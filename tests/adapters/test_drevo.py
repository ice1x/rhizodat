"""drevo branch and participant, embedded (drevo-py) and remote (Bolt), against real engines."""

import contextlib
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from conftest import drevo_embedded_available
from own_prepared import OwnBranches
from rhizodat.adapters.drevo import DrevoBranch, DrevoStore
from rhizodat.core.coordinator import gid_for
from rhizodat.core.identity import new_id
from rhizodat.core.journal import BranchRecord


def raised(call: Callable[[], object]) -> BaseException:
    """The exception ``call`` raises; the type depends on the transport, so no pytest.raises."""
    try:
        call()
    except Exception as exc:
        return exc
    pytest.fail("expected an error")


@pytest.fixture(params=["memory", "file", "bolt"])
def store(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[DrevoStore]:
    if request.param == "bolt":
        dsn = request.getfixturevalue("drevo_bolt_dsn")
    elif not drevo_embedded_available():
        pytest.skip("drevo-py with 2PC is not installed: uv sync --group drevo")
    else:
        dsn = "drevo+mem://" if request.param == "memory" else f"drevo://{tmp_path / 'graph.drevo'}"
    s = DrevoStore(dsn, name="graph")
    opened: list[DrevoBranch] = []
    original = s.branch

    def tracked(dat_txn: uuid.UUID, **kw: Any) -> DrevoBranch:
        branch = original(dat_txn, **kw)
        opened.append(branch)
        return branch

    s.branch = tracked  # type: ignore[method-assign]
    yield s
    try:
        for branch in opened:  # a failed test must not leave the graph fenced
            with contextlib.suppress(Exception):
                branch.rollback()
        own = OwnBranches()  # only this test's gids: the Bolt server is shared
        for branch in opened:
            own.note(branch.dat_txn)
        own.abort_prepared(s.name, s.participant())
    finally:
        s.close()


def label() -> str:
    """A label unique to the test, so tests on a shared Bolt server never see each other."""
    return f"T{uuid.uuid4().hex[:10]}"


def count(store: DrevoStore, lbl: str) -> int:
    return int(store.execute(f"MATCH (n:{lbl}) RETURN count(n) AS n").one()["n"])


def test_execute_returns_rows(store: DrevoStore) -> None:
    lbl = label()
    # Not `title`: drevo keeps node titles unique across the whole graph.
    store.execute(f"CREATE (:{lbl} {{heading: $h}})", {"h": "hello"})
    result = store.execute(f"MATCH (n:{lbl}) RETURN n.heading AS heading")
    assert result.all() == [{"heading": "hello"}]


def test_read_only_reads_and_refuses_a_write(store: DrevoStore) -> None:
    lbl = label()
    store.execute(f"CREATE (:{lbl} {{heading: 'kept'}})")
    rows = store.read_only(f"MATCH (n:{lbl}) RETURN n.heading AS heading").all()
    assert rows == [{"heading": "kept"}]
    write = f"CREATE (:{lbl} {{heading: 'dropped'}})"
    # Refused before it runs, by a server (ice1x/drevo#825) and embedded (ice1x/drevo#853).
    with pytest.raises(Exception, match="READ session or transaction may not write"):
        store.read_only(write)
    assert count(store, lbl) == 1


def test_read_only_stops_at_the_limit(store: DrevoStore) -> None:
    lbl = label()
    store.execute(f"UNWIND range(1, 5) AS i CREATE (:{lbl} {{i: i}})")
    rows = store.read_only(f"MATCH (n:{lbl}) RETURN n.i AS i ORDER BY i", limit=2).all()
    assert rows == [{"i": 1}, {"i": 2}]


def test_one_phase_commit_with_applied_marker(store: DrevoStore) -> None:
    lbl, txn = label(), new_id()
    branch = store.branch(txn)
    branch.execute(f"CREATE (:{lbl} {{x: 1}})")
    branch.stage(txn, 7)
    branch.commit_one_phase()
    assert count(store, lbl) == 1
    record = BranchRecord("graph", gid_for(txn, "graph"), True)
    assert store.participant().is_applied(record, txn)
    assert not store.participant().is_applied(record, new_id())


def test_rollback_discards_writes(store: DrevoStore) -> None:
    lbl, txn = label(), new_id()
    branch = store.branch(txn)
    branch.execute(f"CREATE (:{lbl})")
    branch.rollback()
    assert count(store, lbl) == 0


def test_prepare_fences_overlapping_writers_until_finish(store: DrevoStore) -> None:
    """A write to what a prepared branch wrote waits for its outcome: a retryable
    refusal (drevo 0.0.86, embedded and remote, fences only overlapping writes)."""
    lbl, txn = label(), new_id()
    gid = gid_for(txn, "graph")
    store.execute(f"CREATE (:{lbl} {{v: 0}})")
    branch = store.branch(txn)
    branch.execute(f"MATCH (n:{lbl}) SET n.v = 1")
    branch.stage(txn, 1)
    branch.prepare(gid)
    participant = store.participant()
    assert gid in participant.prepared_gids()

    other = store.branch(new_id())
    other.execute(f"MATCH (n:{lbl}) SET n.v = 2")
    fenced = raised(other.commit_one_phase)
    assert other.is_retryable(fenced)  # the prepared fence is transient

    record = BranchRecord("graph", gid, True)
    participant.finish(record, txn, 1)
    assert store.execute(f"MATCH (n:{lbl}) RETURN n.v AS v").one()["v"] == 1
    assert gid not in participant.prepared_gids()
    participant.finish(record, txn, 1)  # unknown gid + marker = already done


def test_a_prepared_branch_lets_writes_elsewhere_pass(store: DrevoStore) -> None:
    """Only overlapping writes are fenced: a write to another part of the graph
    commits while a branch is prepared."""
    lbl, txn = label(), new_id()
    gid = gid_for(txn, "graph")
    store.execute(f"CREATE (:{lbl} {{v: 0}})")
    branch = store.branch(txn)
    branch.execute(f"MATCH (n:{lbl}) SET n.v = 1")
    branch.stage(txn, 1)
    branch.prepare(gid)

    other = store.branch(new_id())
    other.execute(f"CREATE (:{lbl}Elsewhere {{v: 2}})")
    other.commit_one_phase()
    assert count(store, f"{lbl}Elsewhere") == 1

    store.participant().abort(BranchRecord("graph", gid, True))
    assert store.execute(f"MATCH (n:{lbl}) RETURN n.v AS v").one()["v"] == 0


def test_prepared_branch_rollback_lifts_the_fence(store: DrevoStore) -> None:
    lbl, txn = label(), new_id()
    branch = store.branch(txn)
    branch.execute(f"CREATE (:{lbl})")
    branch.stage(txn, 1)
    branch.prepare(gid_for(txn, "graph"))
    branch.rollback()
    assert count(store, lbl) == 0
    store.execute(f"CREATE (:{lbl}After)")  # writes work again
    assert count(store, f"{lbl}After") == 1


def test_abort_is_idempotent(store: DrevoStore) -> None:
    txn = new_id()
    gid = gid_for(txn, "graph")
    branch = store.branch(txn)
    branch.stage(txn, 1)
    branch.prepare(gid)
    record = BranchRecord("graph", gid, True)
    store.participant().abort(record)
    store.participant().abort(record)
    assert gid not in store.participant().prepared_gids()


def test_finish_of_a_rolled_back_gid_is_a_heuristic_outcome(store: DrevoStore) -> None:
    txn = new_id()
    gid = gid_for(txn, "graph")
    branch = store.branch(txn)
    branch.stage(txn, 1)
    branch.prepare(gid)
    record = BranchRecord("graph", gid, True)
    store.participant().abort(record)
    with pytest.raises(RuntimeError, match="heuristic"):
        store.participant().finish(record, txn, 1)


def test_non_transient_errors_are_not_retryable(store: DrevoStore) -> None:
    branch = store.branch(new_id())
    error = raised(lambda: branch.execute("THIS IS NOT CYPHER"))
    assert not branch.is_retryable(error)


def test_embedded_file_store_keeps_prepared_state_across_reopen(tmp_path: Path) -> None:
    if not drevo_embedded_available():
        pytest.skip("drevo-py with 2PC is not installed")
    dsn = f"drevo://{tmp_path / 'graph.drevo'}"
    first = DrevoStore(dsn, name="graph")
    lbl, txn = label(), new_id()
    gid = gid_for(txn, "graph")
    branch = first.branch(txn)
    branch.execute(f"CREATE (:{lbl})")
    branch.stage(txn, 1)
    branch.prepare(gid)
    first.close()  # the process "crashes" with a prepared transaction

    second = DrevoStore(dsn, name="graph")
    assert gid in second.participant().prepared_gids()
    second.participant().finish(BranchRecord("graph", gid, True), txn, 1)
    assert count(second, lbl) == 1
    second.close()


def test_dsn_must_be_drevo() -> None:
    with pytest.raises(ValueError, match="drevo"):
        DrevoStore("postgresql://localhost/x")


# --- capacity --------------------------------------------------------------------------


def test_an_embedded_graph_file_reports_its_disk(store: DrevoStore, tmp_path: Path) -> None:
    import shutil

    free = store.free_space()
    if store.location is not None and store.location[0] == "embedded":
        assert free is not None
        assert abs(free - shutil.disk_usage(tmp_path).free) < 1 << 30
    else:
        assert free is None  # in memory, or a server whose disk is not ours to see


def test_a_bolt_transaction_that_cannot_begin_closes_its_session() -> None:
    """A server that is down fails ``begin_transaction``: the session opened for it
    is closed, not left to the garbage collector (one per retry)."""
    from rhizodat.adapters.drevo import _BoltTx

    class Session:
        closed = False

        def begin_transaction(self) -> None:
            raise ConnectionError("server unavailable")

        def close(self) -> None:
            self.closed = True

    session = Session()
    with pytest.raises(ConnectionError):
        _BoltTx(session)
    assert session.closed


def test_a_bolt_transaction_gets_the_timeout() -> None:
    """``read_only(..., timeout_s=)`` reaches the server as the Bolt transaction
    timeout, which drevo enforces from 0.0.86 (older servers ignore it)."""
    from rhizodat.adapters.drevo import _BoltTx

    class Session:
        def __init__(self) -> None:
            self.kwargs: list[dict[str, object]] = []

        def begin_transaction(self, **kwargs: object) -> object:
            self.kwargs.append(kwargs)
            return object()

        def close(self) -> None:
            pass

    session = Session()
    _BoltTx(session, timeout_s=2.5)
    _BoltTx(session)
    assert session.kwargs == [{"timeout": 2.5}, {}]


def test_drevo_stops_a_read_only_query_past_its_timeout(store: DrevoStore) -> None:
    """A query that would run for a long time ends at ``timeout_s`` with an error,
    and the graph keeps serving, embedded and remote."""
    heavy = (
        "UNWIND range(1, 2000) AS a UNWIND range(1, 2000) AS b UNWIND range(1, 50) AS c"
        " RETURN count(*) AS n"
    )
    started = time.monotonic()
    with pytest.raises(Exception, match=r"TransactionTimedOut|exceeded the 1000 ms"):
        store.read_only(heavy, timeout_s=1.0).all()
    assert time.monotonic() - started < 15
    assert store.read_only("RETURN 1 AS one").one()["one"] == 1


@pytest.mark.parametrize(
    ("timeout_s", "timeout_ms"), [(None, None), (2.5, 2500), (0.0001, 1), (0.0, 0)]
)
def test_an_embedded_transaction_gets_the_access_mode_and_timeout(
    timeout_s: float | None, timeout_ms: int | None
) -> None:
    """A timeout below a millisecond is rounded up: drevo-py reads 0 as no timeout."""
    from rhizodat.adapters.drevo import _Embedded

    class Db:
        def __init__(self) -> None:
            self.calls: list[dict[str, object]] = []

        def begin(self, **kwargs: object) -> object:
            self.calls.append(kwargs)
            return object()

    embedded = _Embedded.__new__(_Embedded)
    embedded._db = Db()
    embedded.begin(timeout_s, read=True)
    embedded.begin()
    assert embedded._db.calls == [
        {"access": "read", "timeout_ms": timeout_ms},
        {"access": "write", "timeout_ms": None},
    ]


def test_an_unknown_gid_over_bolt_is_told_by_its_code() -> None:
    """The server's code decides (ice1x/drevo#590), whatever the message says."""
    neo4j = pytest.importorskip("neo4j")
    from rhizodat.adapters.drevo import _Bolt, _UnknownGid

    def failing(code: str, message: str) -> _Bolt:
        error = neo4j.exceptions.Neo4jError._hydrate_neo4j(code=code, message=message)

        def execute(query: str, params: object) -> object:
            raise error

        bolt = _Bolt.__new__(_Bolt)
        bolt._neo4j = neo4j
        bolt.execute = execute  # type: ignore[method-assign, assignment]
        return bolt

    unknown = "Neo.ClientError.Transaction.UnknownPreparedTransaction"
    with pytest.raises(_UnknownGid):
        failing(unknown, "reworded").commit_prepared("dat:x")
    other = "Neo.ClientError.Statement.SemanticError"
    with pytest.raises(neo4j.exceptions.ClientError):
        failing(other, "no transaction is prepared as").rollback_prepared("dat:x")


def test_a_read_only_query_cannot_resolve_a_prepared_branch(store: DrevoStore) -> None:
    """rhizodat-MCP's query runs in a READ transaction, where drevo refuses the
    procedures that change the server's state: an agent cannot roll back another
    meta-transaction's prepared branch (drevo 0.0.90 refuses them for the access
    mode; 0.0.86 already did inside any explicit transaction)."""
    txn = new_id()
    gid = gid_for(txn, "graph")
    branch = store.branch(txn)
    branch.stage(txn, 1)
    branch.prepare(gid)
    try:
        for call in ("drevo.tx.rollbackPrepared($gid)", "drevo.tx.commitPrepared($gid)"):
            with pytest.raises(Exception, match="READ session or transaction may not call"):
                store.read_only(f"CALL {call}", {"gid": gid}, timeout_s=10).all()
        assert gid in store.participant().prepared_gids()
    finally:
        branch.rollback()


@pytest.mark.parametrize(
    "call",
    [
        "drevo.events.post('rhizodat.test', {})",
        "drevo.extract.entities('Ada wrote the first program')",
        "apoc.trigger.install('neo4j', 't', 'RETURN 1', {})",
    ],
)
def test_a_read_only_query_cannot_call_a_procedure_with_outside_effects(
    store: DrevoStore, call: str
) -> None:
    """A READ transaction is refused any procedure off drevo's read list before it
    runs (drevo 0.0.90): an agent's "read" cannot post events, call the chat
    model or install a trigger."""
    with pytest.raises(Exception, match="READ session or transaction may not call"):
        store.read_only(f"CALL {call}").all()


def test_a_read_only_bolt_session_asks_for_read_access() -> None:
    """``read_only`` opens a READ session: a server that honours the access mode
    (ice1x/drevo#825) refuses writes and procedures with outside effects."""
    from rhizodat.adapters.drevo import _Bolt

    class Driver:
        def __init__(self) -> None:
            self.sessions: list[dict[str, object]] = []

        def session(self, **kwargs: object) -> object:
            self.sessions.append(kwargs)

            class Session:
                def begin_transaction(self, **kwargs: object) -> object:
                    return object()

                def close(self) -> None:
                    pass

            return Session()

    bolt = _Bolt.__new__(_Bolt)
    bolt._neo4j = pytest.importorskip("neo4j")
    bolt._driver = Driver()
    bolt.begin(read=True)
    bolt.begin()
    assert bolt._driver.sessions == [{"default_access_mode": "READ"}, {}]
