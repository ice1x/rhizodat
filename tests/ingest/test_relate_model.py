"""The optional relationship ranker: references whose names do not say so.

A bug tracker exports people, bugs and tasks. A bug has an ``owner`` and an
``assignee`` (people), a task a ``parent`` (another task); a bug's
``severity`` is 1..5 and its ``votes`` lie within the people ids. The name
rule finds none of the references; the ranker scores every candidate from
names and values together, says which features drove each score and which
model scored it, and leaves the decision to a person. Without the model the
behaviour is the rule's.
"""

from pathlib import Path
from typing import Any

import pytest
from faker import Faker

from rhizodat.ingest.linear import LinearModel, fit
from rhizodat.ingest.relate import infer_relationships, read_tables
from rhizodat.ingest.relate_model import (
    EVAL_SEED,
    FEATURES,
    RelationshipModel,
    candidates,
    evaluate,
    features,
    labelled_schemas,
    load_model,
    main,
    rank_relationships,
    rule_relationships,
)


def write(path: Path, header: str, rows: list[str]) -> Path:
    path.write_text("\n".join([header, *rows]) + "\n")
    return path


@pytest.fixture
def tracker(tmp_path: Path, faker: Faker) -> dict[str, Path]:
    people = range(1, 31)
    bugs = [
        f"{i},{faker.random_element(people)},{faker.random_element(people)},"
        f'{faker.random_int(1, 5)},{faker.random_int(1, 30)},"{faker.sentence()}"'
        for i in range(1, 121)
    ]
    tasks = [
        f"{i},{'' if i <= 5 else faker.random_int(1, i - 1)},{faker.word()}" for i in range(1, 61)
    ]
    return {
        "people": write(
            tmp_path / "people.csv", "id,name", [f'{i},"{faker.name()}"' for i in people]
        ),
        "bugs": write(tmp_path / "bugs.csv", "id,owner,assignee,severity,votes,title", bugs),
        "tasks": write(tmp_path / "tasks.csv", "id,parent,title", tasks),
    }


@pytest.fixture(scope="module")
def model() -> RelationshipModel:
    return load_model()


def accepted(ranked: list[Any]) -> set[tuple[str, str, str]]:
    return {(r.table, r.column, r.target) for r in ranked if r.accepted}


def test_misnamed_references_are_found_and_quantities_are_not(
    tracker: dict[str, Path], model: RelationshipModel
) -> None:
    tables = read_tables(tracker)
    assert [r for r in infer_relationships(tables) if r.accepted] == [], "the rule finds none"

    ranked = rank_relationships(tables, model)
    assert accepted(ranked) == {
        ("bugs", "owner", "people"),
        ("bugs", "assignee", "people"),
        ("tasks", "parent", "tasks"),
    }
    by = {(r.table, r.column, r.target): r for r in ranked}
    severity = by[("bugs", "severity", "people")]
    assert not severity.accepted
    assert severity.score < 0.5
    owner = by[("bugs", "owner", "people")]
    assert owner.source == "rhizodat-relate@1"
    assert owner.relationship.key == "id"
    assert owner.relationship.matched == owner.relationship.total == 120
    assert len(owner.drivers) == 3
    assert all(f in FEATURES for f, _ in owner.drivers)
    assert ranked == sorted(ranked, key=lambda r: -r.score)


def test_every_candidate_shares_values_with_its_target(tracker: dict[str, Path]) -> None:
    tables = read_tables(tracker)
    pairs = {(c.table, c.column, c.target) for c in candidates(tables)}
    assert ("bugs", "title", "people") not in pairs  # no shared value
    assert ("bugs", "id", "people") not in pairs  # a table's key refers to nothing
    assert ("bugs", "owner", "people") in pairs
    for c in candidates(tables):
        assert len(features(tables, c)) == len(FEATURES)


def test_the_model_is_shipped_with_its_provenance(model: RelationshipModel) -> None:
    assert model.source == "rhizodat-relate@1"
    assert model.linear.features == FEATURES
    assert set(model.linear.classes) == {"no", "yes"}
    assert len(model.linear.trained_on) == 64
    assert RelationshipModel.from_json(model.to_json()) == model


def test_on_held_out_schemas_the_ranker_beats_the_rule(model: RelationshipModel) -> None:
    held_out = labelled_schemas(EVAL_SEED)
    rule = evaluate(rule_relationships, held_out)
    ranker = evaluate(lambda tables: rank_relationships(tables, model), held_out)
    assert ranker.recall > rule.recall, (ranker, rule)
    assert ranker.precision >= 0.9, ranker
    assert rule.precision >= 0.9, rule


def test_the_labelled_schemas_are_seeded() -> None:
    first = labelled_schemas(5, n=3)
    again = labelled_schemas(5, n=3)
    assert [(sorted(t), truth) for t, truth in first] == [(sorted(t), truth) for t, truth in again]
    for tables, truth in first:
        for table, column, target in truth:
            assert column in tables[table].columns
            assert tables[target].key is not None


def test_two_class_models_predict_and_explain() -> None:
    rows = [[0.0, 1.0], [0.1, 0.9], [1.0, 0.0], [0.9, 0.2]]
    linear = fit(
        rows, ["no", "no", "yes", "yes"], features=("a", "b"), name="t", version="0", trained_on="x"
    )
    p = linear.probabilities([1.0, 0.0])
    assert p["yes"] > 0.5 > p["no"]
    assert p["yes"] + p["no"] == pytest.approx(1)
    yes, no = linear.contributions([1.0, 0.0], "yes"), linear.contributions([1.0, 0.0], "no")
    assert yes == {k: -v for k, v in no.items()}
    with pytest.raises(ValueError, match="other features"):
        LinearModel.from_json(linear.to_json(), ("a",))


def test_training_writes_the_model_and_compares(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    import rhizodat.ingest.relate_model as rm

    small = rm.labelled_schemas
    monkeypatch.setattr(rm, "labelled_schemas", lambda seed: small(seed, n=12))
    out = tmp_path / "model.json"
    assert main(["--out", str(out)]) == 0
    assert load_model(out).source == "rhizodat-relate@1"
    lines = capsys.readouterr().out.splitlines()
    assert [line.split(":")[0] for line in lines] == ["rule", "rhizodat-relate@1"]


def _named(tables: dict[str, Any], table: str, column: str, target: str) -> dict[str, float]:
    [c] = [
        c for c in candidates(tables) if (c.table, c.column, c.target) == (table, column, target)
    ]
    return dict(zip(FEATURES, features(tables, c), strict=True))


def test_the_features_read_names_and_values(tracker: dict[str, Path]) -> None:
    tables = read_tables(tracker)
    owner = _named(tables, "bugs", "owner", "people")
    assert owner["role_names_people"] == 1.0
    assert owner["quantity_name"] == 0.0
    assert owner["self_reference"] == 0.0
    assert owner["coverage"] == 1.0
    assert owner["integer_values"] == 1.0
    assert owner["key_is_text"] == 0.0
    severity = _named(tables, "bugs", "severity", "people")
    assert severity["quantity_name"] == 1.0
    assert severity["small_values"] == 1.0
    assert severity["target_reach"] <= 5 / 30
    parent = _named(tables, "tasks", "parent", "tasks")
    assert parent["relation_names_self"] == 1.0
    assert parent["self_reference"] == 1.0
    assert parent["missing_share"] == pytest.approx(5 / 60)


def test_names_are_read_through_suffixes_case_and_prefixes(tmp_path: Path) -> None:
    people = write(tmp_path / "crm_people.csv", "id,name", ["1,a", "2,b", "3,c"])
    customers = write(tmp_path / "customers.csv", "code,name", ["C1,x", "C2,y", "C3,z"])
    deals = write(
        tmp_path / "deals.csv",
        "id,ownerId,customer_code,CustomerRef",
        ["1,1,C1,C2", "2,2,C2,C3", "3,3,C3,C1"],
    )
    tables = read_tables({"crm_people": people, "customers": customers, "deals": deals})
    owner = _named(tables, "deals", "ownerId", "crm_people")
    assert owner["role_names_people"] == 1.0, "camelCase, an id suffix and a table prefix"
    assert owner["id_suffix"] == 1.0
    for column in ("customer_code", "CustomerRef"):
        named = _named(tables, "deals", column, "customers")
        assert named["name_exact"] == 1.0, column
        assert named["key_is_text"] == 1.0
        assert named["integer_values"] == 0.0


def test_a_column_refers_to_one_table(tmp_path: Path, model: RelationshipModel) -> None:
    """Warehouses and people both have ids 1..20: a ``warehouse`` column meets both."""
    people = write(tmp_path / "people.csv", "id,name", [f"{i},p{i}" for i in range(1, 21)])
    warehouses = write(tmp_path / "warehouses.csv", "id,city", [f"{i},c{i}" for i in range(1, 21)])
    items = write(
        tmp_path / "items.csv", "id,warehouse", [f"{i},{i % 20 + 1}" for i in range(1, 61)]
    )
    tables = read_tables({"people": people, "warehouses": warehouses, "items": items})
    ranked = [r for r in rank_relationships(tables, model) if r.column == "warehouse"]
    assert {"people", "warehouses"} <= {r.target for r in ranked}
    assert accepted(ranked) == {("items", "warehouse", "warehouses")}
    assert ranked[0].target == "warehouses"
