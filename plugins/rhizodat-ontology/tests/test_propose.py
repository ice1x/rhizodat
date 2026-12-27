"""Proposing an ontology with Claude, and applying what a person accepted.

A bug tracker hands its exports (people, bugs, comments) to the plugin. The
model sees each table's columns and a few rows and proposes classes and
relationships with a confidence and a reason. The proposal names the model,
the prompt version and a hash of the sample; every relationship starts
unaccepted. ``apply`` loads only what a person accepted, after checking it
against the data. The client here is a stand-in: no request leaves the test.
"""

import json
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from faker import Faker
from rhizodat_ontology import (
    PROMPT_VERSION,
    ProposalError,
    ProposalRefused,
    accepted_relationships,
    propose,
)


def write(path: Path, header: str, rows: list[str]) -> Path:
    path.write_text("\n".join([header, *rows]) + "\n")
    return path


@pytest.fixture
def exports(tmp_path: Path, faker: Faker) -> dict[str, Path]:
    return {
        "people": write(
            tmp_path / "people.csv", "id,name", [f'{i},"{faker.name()}"' for i in range(1, 6)]
        ),
        "bugs": write(
            tmp_path / "bugs.csv",
            "id,title,reporter",
            [f'{i},"{faker.sentence()}",{faker.random_int(1, 5)}' for i in range(1, 21)],
        ),
    }


ANSWER = {
    "classes": [
        {
            "table": "people",
            "label": "Person",
            "description": "someone who reports bugs",
            "key": "id",
            "properties": [{"column": "name", "meaning": "full name"}],
        },
        {
            "table": "bugs",
            "label": "Bug",
            "description": "a reported defect",
            "key": "id",
            "properties": [{"column": "title", "meaning": "one-line summary"}],
        },
    ],
    "relationships": [
        {
            "table": "bugs",
            "column": "reporter",
            "target": "people",
            "name": "reported_by",
            "confidence": 0.9,
            "reason": "reporter values are people ids",
        },
        {
            "table": "bugs",
            "column": "assignee",
            "target": "people",
            "name": "assigned_to",
            "confidence": 0.4,
            "reason": "guessed",
        },
    ],
    "notes": "comments were not provided",
}


class FakeMessages:
    def __init__(self, answer: object, stop_reason: str = "end_turn") -> None:
        self.answer = answer
        self.stop_reason = stop_reason
        self.calls: list[dict[str, Any]] = []

    def create(self, **kwargs: Any) -> Any:  # noqa: ANN401
        self.calls.append(kwargs)
        text = self.answer if isinstance(self.answer, str) else json.dumps(self.answer)
        return SimpleNamespace(
            model=kwargs["model"],
            stop_reason=self.stop_reason,
            stop_details=SimpleNamespace(category="cyber")
            if self.stop_reason == "refusal"
            else None,
            content=[
                SimpleNamespace(type="thinking", thinking=""),
                SimpleNamespace(type="text", text=text),
            ],
        )


def client(answer: object = ANSWER, stop_reason: str = "end_turn") -> Any:  # noqa: ANN401
    messages = FakeMessages(answer, stop_reason)
    return SimpleNamespace(beta=SimpleNamespace(messages=messages), messages_=messages)


def test_a_proposal_carries_classes_relationships_and_provenance(exports: dict[str, Path]) -> None:
    c = client()
    proposal = propose(exports, client=c)

    [call] = c.messages_.calls
    assert call["model"] == "claude-opus-5-5"
    assert call["output_config"]["effort"] == "high"
    assert call["output_config"]["format"]["type"] == "json_schema"
    assert call["fallbacks"] == "default"
    assert "server-side-fallback-2026-07-01" in call["betas"]
    prompt = call["messages"][0]["content"]
    assert "bugs" in prompt  # the tables' columns and rows
    assert "reporter" in prompt

    assert proposal["provenance"]["model"] == "claude-opus-5-5"
    assert proposal["provenance"]["prompt_version"] == PROMPT_VERSION
    assert len(proposal["provenance"]["sample_sha256"]) == 64
    assert [c["label"] for c in proposal["classes"]] == ["Person", "Bug"]
    kept = proposal["relationships"]
    assert [(r["column"], r["accepted"]) for r in kept] == [("reporter", False)]
    # A relationship on a column the data does not have is dropped, and said so.
    assert any("assignee" in n for n in proposal["dropped"])


def test_the_model_sees_what_the_rules_found_in_each_column(tmp_path: Path, faker: Faker) -> None:
    exports = {
        "people": write(
            tmp_path / "people.csv",
            "id,name,email",
            [f'{i},"{faker.name()}",{faker.email()}' for i in range(1, 11)],
        ),
    }
    c = client()
    propose(exports, client=c)
    [call] = c.messages_.calls
    sample = json.loads(call["messages"][0]["content"].split("\n", 1)[1])
    assert sample["people"]["semantic"] == {
        "email": {"kind": "email", "confidence": 1.0, "personal": True, "source": "rules"}
    }
    assert "semantic" in call["system"]
    assert PROMPT_VERSION == "3"


def test_the_sample_hash_follows_the_data(exports: dict[str, Path]) -> None:
    first = propose(exports, client=client())["provenance"]["sample_sha256"]
    exports["people"].write_text("id,name\n1,Ada\n")
    assert propose(exports, client=client())["provenance"]["sample_sha256"] != first


def test_refusals_and_broken_answers_raise(exports: dict[str, Path]) -> None:
    with pytest.raises(ProposalRefused, match="cyber"):
        propose(exports, client=client(stop_reason="refusal"))
    with pytest.raises(ProposalError, match="max_tokens"):
        propose(exports, client=client(stop_reason="max_tokens"))
    with pytest.raises(ProposalError, match="not JSON"):
        propose(exports, client=client("{nope"))


def test_only_accepted_relationships_are_applied(exports: dict[str, Path]) -> None:
    proposal = propose(exports, client=client())
    assert accepted_relationships(proposal) == []
    proposal["relationships"][0]["accepted"] = True
    [rel] = accepted_relationships(proposal)
    assert (rel["table"], rel["column"], rel["target"]) == ("bugs", "reporter", "people")


# --- applying -----------------------------------------------------------------------------


@pytest.fixture
def graph() -> Any:  # noqa: ANN401
    from conftest import drevo_embedded_available
    from rhizodat import Rhizodat

    if not drevo_embedded_available():
        pytest.skip("drevo-py with 2PC is not installed: uv sync --group drevo")
    d = Rhizodat(stores={"graph": "drevo+mem://"})
    yield d
    d.close()


def test_apply_loads_only_what_was_accepted(exports: dict[str, Path], graph: Any) -> None:  # noqa: ANN401
    from rhizodat_ontology import apply

    proposal = propose(exports, client=client())
    with pytest.raises(ProposalError, match="no relationship is accepted"):
        apply(graph, proposal, store="graph")
    proposal["relationships"][0]["accepted"] = True
    report = apply(graph, proposal, store="graph")
    [rel] = report.relationships
    assert (rel.matched, rel.total) == (20, 20)
    assert (report.nodes, report.edges) == (25, 20)
    with pytest.raises(ProposalError, match="format"):
        apply(graph, {**proposal, "format": 99}, store="graph")


def test_the_cli_proposes_and_applies(
    exports: dict[str, Path],
    tmp_path: Path,
    graph: Any,  # noqa: ANN401
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import rhizodat_ontology
    from rhizodat_ontology.cli import main

    monkeypatch.setattr(rhizodat_ontology, "_client", client)
    out = tmp_path / "proposal.json"
    assert main(["propose", *map(str, exports.values()), "-o", str(out)]) == 0
    assert "2 classes, 1 relationships" in capsys.readouterr().out

    monkeypatch.setenv("RHIZODAT_STORE_GRAPH", "drevo+mem://")
    assert main(["apply", str(out), "--store", "graph"]) == 2
    assert "no relationship is accepted" in capsys.readouterr().err
    reviewed = json.loads(out.read_text())
    reviewed["relationships"][0]["accepted"] = True
    out.write_text(json.dumps(reviewed))
    assert main(["apply", str(out), "--store", "graph"]) == 0
    assert "bugs.reporter -> people.id  20/20" in capsys.readouterr().out

    monkeypatch.setattr(rhizodat_ontology, "_client", lambda: client(stop_reason="refusal"))
    assert main(["propose", *map(str, exports.values()), "-o", str(out)]) == 1
    assert main(["apply", str(tmp_path / "missing.json"), "--store", "graph"]) == 2


# --- the local pre-filter (#140) -----------------------------------------------------------


@pytest.fixture
def tracker(tmp_path: Path, faker: Faker) -> dict[str, Path]:
    """People and bugs: a reporter id (clearly a person), a severity (clearly not), and
    a ``ref`` column half of whose values are people ids (unclear)."""
    return {
        "people": write(
            tmp_path / "people.csv", "id,name", [f'{i},"{faker.name()}"' for i in range(1, 31)]
        ),
        "bugs": write(
            tmp_path / "bugs.csv",
            "id,title,reporter_id,severity,ref",
            [
                f'{i},"{faker.sentence()}",{faker.random_int(1, 30)},{faker.random_int(1, 5)},'
                f"{faker.random_int(1, 30) if i % 2 else faker.random_int(500, 900)}"
                for i in range(1, 81)
            ],
        ),
    }


def _request(call: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    tables_part, _, relations_part = call["messages"][0]["content"].partition(
        "\n\nRelationships, as JSON:\n\n"
    )
    return json.loads(tables_part.split("\n", 1)[1]), json.loads(relations_part)


REPORTER_TOO = {
    **ANSWER,
    "relationships": [
        {
            "table": "bugs",
            "column": "reporter_id",
            "target": "people",
            "name": "reported_by",
            "confidence": 0.8,
            "reason": "reporters are people",
        },
        {
            "table": "bugs",
            "column": "ref",
            "target": "people",
            "name": "refers_to",
            "confidence": 0.3,
            "reason": "half the values are people ids",
        },
    ],
}


def test_the_ranker_settles_what_it_is_sure_of_and_asks_about_the_rest(
    tracker: dict[str, Path],
) -> None:
    from rhizodat.ingest.relate_model import load_model

    ranker = load_model()
    c = client(REPORTER_TOO)
    proposal = propose(tracker, client=c, ranker=ranker)

    [call] = c.messages_.calls
    sample, relations = _request(call)
    assert relations["settled"] == ["bugs.reporter_id -> people"]
    asked = {(r["table"], r["column"], r["target"]) for r in relations["candidates"]}
    assert ("bugs", "ref", "people") in asked
    assert ("bugs", "reporter_id", "people") not in asked
    assert ("bugs", "severity", "people") not in asked
    assert len(sample["bugs"]["rows"]) == 5, "fewer rows: the ranker read all of them"
    assert "candidates" in call["system"]

    by = {(r["table"], r["column"], r["target"]): r for r in proposal["relationships"]}
    reporter = by[("bugs", "reporter_id", "people")]
    assert reporter["source"] == "rhizodat-relate@1"
    assert reporter["confidence"] >= 0.95
    assert reporter["accepted"] is False, "a person still decides"
    assert by[("bugs", "ref", "people")]["source"] == "model"
    assert any(
        "bugs.reporter_id -> people: settled by the ranker" in d for d in proposal["dropped"]
    )
    rejected = {(r["table"], r["column"], r["target"]) for r in proposal["rejected"]}
    assert ("bugs", "severity", "people") in rejected
    assert all(r["score"] <= 0.05 for r in proposal["rejected"])
    assert proposal["provenance"]["ranker"] == {
        "source": "rhizodat-relate@1",
        "trained_on": ranker.linear.trained_on,
        "band": [0.05, 0.95],
    }


def test_the_band_decides_how_much_is_settled(tracker: dict[str, Path]) -> None:
    from rhizodat.ingest.relate_model import load_model

    ranker = load_model()
    c = client(REPORTER_TOO)
    proposal = propose(tracker, client=c, ranker=ranker, band=(0.0, 1.0), sample_rows=20)
    _, relations = _request(c.messages_.calls[0])
    assert relations["settled"] == []
    assert len(relations["candidates"]) >= 3
    assert proposal["rejected"] == []
    assert {r["source"] for r in proposal["relationships"]} == {"model"}
    with pytest.raises(ValueError, match="band"):
        propose(tracker, client=client(), ranker=ranker, band=(0.9, 0.1))


def test_without_a_ranker_nothing_changes(exports: dict[str, Path]) -> None:
    c = client()
    proposal = propose(exports, client=c)
    content = c.messages_.calls[0]["messages"][0]["content"]
    assert "Relationships, as JSON" not in content
    assert len(json.loads(content.split("\n", 1)[1])["bugs"]["rows"]) == 20
    assert "ranker" not in proposal["provenance"]
    assert proposal["rejected"] == []
    assert {r["source"] for r in proposal["relationships"]} == {"model"}


def test_the_cli_prefilters_when_asked(
    tracker: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import rhizodat_ontology
    from rhizodat_ontology.cli import main

    c = client(REPORTER_TOO)
    monkeypatch.setattr(rhizodat_ontology, "_client", lambda: c)
    out = tmp_path / "proposal.json"
    files = [str(p) for p in tracker.values()]
    assert main(["propose", *files, "-o", str(out), "--prefilter"]) == 0
    printed = capsys.readouterr().out
    assert re.search(r"1 settled by rhizodat-relate@1, \d+ rejected by it", printed)
    assert json.loads(out.read_text())["provenance"]["ranker"]["band"] == [0.05, 0.95]

    assert main(["propose", *files, "-o", str(out), "--prefilter", "--band", "0,1"]) == 0
    assert "0 settled by" in capsys.readouterr().out
    assert main(["propose", *files, "-o", str(out), "--prefilter", "--band", "x"]) == 2
    assert "cannot use the pre-filter" in capsys.readouterr().err
    bad = ["propose", *files, "-o", str(out), "--prefilter", str(tmp_path / "no.json")]
    assert main(bad) == 2
    assert main(["propose", *files, "-o", str(out), "--prefilter", "--band", "0.9,0.1"]) == 2
    assert "band" in capsys.readouterr().err


def test_the_benchmark_measures_both_modes(capsys: pytest.CaptureFixture[str]) -> None:
    from rhizodat_ontology.bench import main

    assert main(["--schemas", "8"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].startswith("8 schemas, ")
    assert lines[1].startswith("without the pre-filter: prompt ")
    assert "agreement" in lines[2]
    assert re.fullmatch(r"prompt -?\d+% shorter", lines[3])

    empty = client({"classes": [], "relationships": [], "notes": ""})
    assert main(["--schemas", "3", "--live"], client=empty) == 0
    live = capsys.readouterr().out.splitlines()
    assert "tokens in" in live[1]
    assert "precision" in live[2]
    assert len(empty.messages_.calls) == 6, "one request per schema and mode"
