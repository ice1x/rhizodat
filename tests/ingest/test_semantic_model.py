"""The optional semantic classifier: trained on synthetic columns, measured
against the rules, shipped as JSON weights.

An export from a messy CRM: a phone column written in national formats, an
email column with a share of junk. The rules need 90 % of the values to match
and name neither; the model, looking at the column as a whole, does. Its hints
name the model and its version, and it stays optional: without it, import
hints are the rules' alone.
"""

import json
from pathlib import Path

import pytest
from faker import Faker
from sklearn.linear_model import LogisticRegression

from rhizodat.ingest import infer_schema
from rhizodat.ingest.semantic import detect, semantic_hints
from rhizodat.ingest.semantic_model import (
    BUNDLED,
    EVAL_SEED,
    FEATURES,
    NONE,
    SemanticModel,
    evaluate,
    features,
    labelled_columns,
    load_model,
    main,
    rules_then,
    train,
)


@pytest.fixture(scope="module")
def model() -> SemanticModel:
    return load_model()


def test_the_shipped_model_says_what_it_is(model: SemanticModel) -> None:
    assert model.source == "rhizodat-semantic@1"
    assert model.features == FEATURES
    assert set(model.classes) == {
        NONE,
        "email",
        "phone",
        "iban",
        "uuid",
        "country_code",
        "currency_code",
    }
    assert len(model.trained_on) == 64
    assert BUNDLED.stat().st_size < 64_000


def test_it_names_what_the_rules_miss(model: SemanticModel, faker: Faker) -> None:
    noisy = [faker.email() for _ in range(80)] + [faker.word() for _ in range(20)]
    assert detect(noisy) is None  # 80 % match: below the rules' bar
    hint = model.predict(noisy, "contact")
    assert hint is not None
    assert (hint.column, hint.kind, hint.personal, hint.source) == (
        "contact",
        "email",
        True,
        "rhizodat-semantic@1",
    )
    assert hint.checked == 100

    assert model.predict([faker.sentence() for _ in range(50)]) is None
    assert model.predict([faker.name() for _ in range(50)]) is None
    assert model.predict(["a", "b"]) is None, "too few values to tell"


def test_it_predicts_as_scikit_learn_does(faker: Faker) -> None:
    columns = labelled_columns(seed=7, n=140)
    trained = train(columns)
    # the same fit, kept as scikit-learn's own object
    rows = [features([v.strip() for v in values if v.strip()]) for values, _ in columns]
    x = [
        [(v - m) / s for v, m, s in zip(r, trained.linear.mean, trained.linear.scale, strict=True)]
        for r in rows
    ]
    fitted = LogisticRegression(max_iter=5000).fit(x, [label for _, label in columns])
    for (values, _), expected in zip(columns[:20], fitted.predict_proba(x[:20]), strict=True):
        ours = trained.probabilities(values)
        assert ours is not None
        for cls, p in zip(fitted.classes_, expected, strict=True):
            assert ours[str(cls)] == pytest.approx(p, abs=1e-6)


def test_training_records_its_data() -> None:
    columns = labelled_columns(seed=3, n=70)
    assert labelled_columns(seed=3, n=70) == columns, "the synthetic set is seeded"
    first, again = train(columns), train(columns)
    assert first.trained_on == again.trained_on
    assert train(labelled_columns(seed=4, n=70)).trained_on != first.trained_on


def test_the_model_round_trips_and_refuses_other_features(
    model: SemanticModel, tmp_path: Path
) -> None:
    assert SemanticModel.from_json(model.to_json()) == model
    raw = json.loads(model.to_json())
    raw["features"] = raw["features"][:-1]
    with pytest.raises(ValueError, match="trained on other features"):
        SemanticModel.from_json(json.dumps(raw))
    path = tmp_path / "m.json"
    path.write_text(model.to_json())
    assert load_model(path) == model


def test_a_class_this_version_does_not_know_gives_no_hint(
    model: SemanticModel, faker: Faker
) -> None:
    renamed = SemanticModel.from_json(model.to_json().replace('"email"', '"e_mail"'))
    assert renamed.predict([faker.email() for _ in range(50)]) is None


def test_on_held_out_columns_the_model_beats_the_rules(model: SemanticModel) -> None:
    held_out = labelled_columns(EVAL_SEED)
    rules = evaluate(detect, held_out)
    alone = evaluate(model.predict, held_out)
    both = evaluate(rules_then(model), held_out)
    assert rules.precision >= 0.98, rules
    assert alone.accuracy > rules.accuracy, (alone, rules)
    assert both.recall > rules.recall, (both, rules)


def test_import_hints_use_the_model_only_when_asked(
    model: SemanticModel, tmp_path: Path, faker: Faker
) -> None:
    source = tmp_path / "contacts.csv"
    lines = ["contact"] + [faker.email() if i % 5 else faker.word() for i in range(100)]
    source.write_text("\n".join(lines) + "\n")
    schema = infer_schema(source)
    assert semantic_hints(source, schema) == ()
    [hint] = semantic_hints(source, schema, model=model)
    assert (hint.column, hint.kind, hint.source) == ("contact", "email", model.source)


def test_training_writes_the_model_and_compares(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    import rhizodat.ingest.semantic_model as sm

    small = sm.labelled_columns
    monkeypatch.setattr(sm, "labelled_columns", lambda seed: small(seed, n=70))
    out = tmp_path / "model.json"
    assert main(["--out", str(out)]) == 0
    assert load_model(out).source == "rhizodat-semantic@1"
    lines = capsys.readouterr().out.splitlines()
    assert [line.split(":")[0] for line in lines] == [
        "rules",
        "rhizodat-semantic@1",
        "rules, then rhizodat-semantic@1",
    ]
