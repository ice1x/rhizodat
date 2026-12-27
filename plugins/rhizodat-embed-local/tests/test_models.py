"""The shipped models, run for real; the bug tracker finds duplicates with them.

The weights come from the Hugging Face Hub at pinned commits. Without them in
the local cache these tests skip, unless ``RHIZODAT_EMBED_DOWNLOAD=1`` lets
them download (the drevo-embedded CI job does, with the cache kept between
runs).

A tracker embeds its bug titles into drevo with ``embed_nodes`` and asks
``similar`` for the twin of a new report; the same titles as entities with a
``Vector(384)`` field are searched with ``EntityRepository.similar``. A
Russian team gets its duplicates from the multilingual model.
"""

# @entity adds dat_id and the service times at runtime; mypy cannot see them.
# mypy: disable-error-code="attr-defined, call-arg"

import os
from collections.abc import Iterator
from typing import Annotated

import pytest
from rhizodat_embed_local import E5_SMALL, MINILM, ModelFiles, OnnxEmbedder
from rhizodat_embed_local.bench import duplicates, measure, recall_at

from rhizodat import Rhizodat, Vector, entity
from rhizodat.core.journal import MemoryJournal
from rhizodat.embed import Embedder, HashEmbedder, embed_nodes, similar


def model(files: ModelFiles) -> OnnxEmbedder:
    download = os.environ.get("RHIZODAT_EMBED_DOWNLOAD") == "1"
    embedder = OnnxEmbedder(files, download=download)
    try:
        embedder.embed(["warm up"])
    except FileNotFoundError:
        pytest.skip(f"{files.repo} is not downloaded: set RHIZODAT_EMBED_DOWNLOAD=1")
    return embedder


@pytest.fixture(scope="module")
def minilm() -> OnnxEmbedder:
    return model(MINILM)


@pytest.fixture(scope="module")
def e5() -> OnnxEmbedder:
    return model(E5_SMALL)


def dot(a: list[float], b: list[float]) -> float:
    return sum(x * y for x, y in zip(a, b, strict=True))


def test_minilm_gives_the_reference_similarity(minilm: OnnxEmbedder) -> None:
    """sentence-transformers' own example for all-MiniLM-L6-v2: 0.7553 and 0.2474."""
    food, bread, horse = minilm.embed(
        ["A man is eating food.", "A man is eating a piece of bread.", "A man is riding a horse."]
    )
    assert dot(food, bread) == pytest.approx(0.7553, abs=1e-3)
    assert dot(food, horse) == pytest.approx(0.2474, abs=1e-3)
    assert dot(food, food) == pytest.approx(1.0, abs=1e-5)
    assert minilm.embed(["A man is eating food."]) == [food], "the same text, the same vector"


def test_each_model_finds_duplicates_where_hashing_cannot(
    minilm: OnnxEmbedder, e5: OnnxEmbedder
) -> None:
    pairs = duplicates()
    hashed = HashEmbedder(384)

    def recall(embedder: Embedder, lang: str) -> float:
        flat = [t for pair in pairs[lang] for t in pair]
        return recall_at(embedder.embed(flat), (5,))[5]

    assert recall(minilm, "en") >= 0.95 > recall(hashed, "en")
    assert recall(e5, "ru") >= 0.7 > recall(hashed, "ru")
    assert recall(e5, "en") >= 0.8


def test_the_benchmark_measures_an_embedder() -> None:
    out = measure("hash:384", texts=64)
    assert out["model"] == "hash-384"
    assert set(out) >= {"en_recall@1", "en_recall@5", "ru_recall@5", "texts_per_s", "peak_mb"}
    assert 0 <= out["en_recall@1"] <= out["en_recall@5"] <= 1
    assert recall_at([[1.0, 0.0], [0.9, 0.1], [0.0, 1.0], [0.1, 0.9]], (1,)) == {1: 1.0}
    assert recall_at([[1.0, 0.0], [0.0, 1.0], [0.9, 0.1], [0.1, 0.9]], (1, 3)) == {1: 0.0, 3: 1.0}


# --- in stores -----------------------------------------------------------------------------


@pytest.fixture
def dat() -> Iterator[Rhizodat]:
    from conftest import drevo_embedded_available

    if not drevo_embedded_available():
        pytest.skip("drevo-py with 2PC is not installed: uv sync --group drevo")
    d = Rhizodat(stores={"graph": "drevo+mem://"}, journal=MemoryJournal())
    yield d
    d.close()


def test_duplicate_bugs_in_a_drevo_graph(dat: Rhizodat, minilm: OnnxEmbedder) -> None:
    pairs = duplicates()["en"][:15]
    for i, (title, _) in enumerate(pairs):
        dat.store("graph").execute(
            "MERGE (b:Bug {title: $k}) SET b.summary = $t", {"k": f"bug:{i}", "t": title}
        )
    report = embed_nodes(dat, store="graph", label="Bug", text="summary", embedder=minilm)
    assert (report.embedded, report.model) == (15, minilm.model)
    found = 0
    for i, (_, twin) in enumerate(pairs):
        [nearest] = similar(dat, store="graph", label="Bug", query=twin, embedder=minilm, k=1)
        found += nearest.key == f"bug:{i}"
    assert found >= 14, f"{found} of 15 new reports matched their bug"
    again = embed_nodes(dat, store="graph", label="Bug", text="summary", embedder=minilm)
    assert again.unchanged == 15


@entity(stores={"graph": ["title", "embedding", "model"]}, name="tracker.Issue")
class Issue:
    title: str
    embedding: Annotated[list[float], Vector(384)] | None
    model: str | None


def test_issues_with_a_384_vector_field(dat: Rhizodat, e5: OnnxEmbedder) -> None:
    issues = dat.repository(Issue)
    pairs = duplicates()["ru"][:10]
    titles = [title for title, _ in pairs]
    with dat.unit_of_work():
        for title, vector in zip(titles, e5.embed(titles), strict=True):
            issues.add(Issue(title=title, embedding=vector, model=e5.model))
    found = 0
    for title, twin in pairs:
        [match] = issues.similar("embedding", twin, embedder=e5, k=1)
        found += match.entity.title == title
        assert match.entity.model == e5.model
    assert found >= 8, f"{found} of 10 Russian reports matched their issue"
