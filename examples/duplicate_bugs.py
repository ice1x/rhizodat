"""Recipe: duplicate bugs, by meaning, with a CPU embedder and ``similar``.

A tracker keeps each issue with an embedding of its title (a ``Vector(384)``
field) and the model that made it. A new report is compared with the issues as
they stood when it arrived: its nearest issue is the suggested duplicate.
all-MiniLM-L6-v2 (``rhizodat-embed-local``, ONNX on the CPU) is measured on 40
reports whose duplicate is known, against ``HashEmbedder``, which only matches
shared words. The first run downloads the model (90 MB).
"""

# @entity adds dat_id and the service times at runtime; mypy cannot see them.
# mypy: disable-error-code="attr-defined"

from datetime import UTC, datetime
from typing import Annotated

from _stores import PG
from rhizodat_embed_local import MiniLM
from rhizodat_embed_local.bench import duplicates

from rhizodat import Rhizodat, Vector, entity
from rhizodat.embed import Embedder, HashEmbedder


@entity(stores={"pg": ["title", "embedding", "model"]}, name="recipes.Issue")
class Issue:
    title: str
    embedding: Annotated[list[float], Vector(384)] | None
    model: str | None


pairs = duplicates()["en"]
with Rhizodat(stores={"pg": PG}) as dat:
    issues = dat.repository(Issue)
    filed = [Issue(title=first, embedding=None, model=None) for first, _ in pairs]
    with dat.unit_of_work():
        for issue in filed:
            issues.add(issue)

    def embed_all(embedder: Embedder) -> datetime:
        """Every issue's vector made by ``embedder``: a new version of each."""
        vectors = embedder.embed([issue.title for issue in filed])
        with dat.unit_of_work():
            for issue, vector in zip(filed, vectors, strict=True):
                issue.embedding, issue.model = vector, embedder.model
                issues.update(issue)
        return datetime.now(UTC)

    def matched(embedder: Embedder, known_at: datetime) -> int:
        hits = 0
        for issue, (_, report) in zip(filed, pairs, strict=True):
            [match] = issues.similar("embedding", report, embedder=embedder, k=1, known_at=known_at)
            hits += match.entity.dat_id == issue.dat_id
        return hits

    hashing, minilm = HashEmbedder(384), MiniLM()
    hashed_at = embed_all(hashing)
    embedded_at = embed_all(minilm)  # switching models re-embeds every issue
    print(f"{len(pairs)} new reports, each a duplicate of one filed issue")
    print(f"{hashing.model}: {matched(hashing, hashed_at)} matched")
    print(f"{minilm.model.split('@')[0]}: {matched(minilm, embedded_at)} matched")
    current = issues.get(filed[0].dat_id, known_at=hashed_at)
    assert current is not None
    print(f"as of the switch, issue 1 still had its {current.model} vector")
