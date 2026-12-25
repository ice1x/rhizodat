"""The ONNX embedder without a model: tokens in, pooled vectors out.

A stand-in tokenizer and session (what onnxruntime would return: a hidden
state per token) check the parts the model does not decide: the prefix a
model wants, batching, which inputs a graph takes, mean pooling over real
tokens only, normalising, the model name a vector records, and that nothing
is downloaded until the first text is embedded.
"""

import math
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest
from rhizodat_embed_local import (
    E5_SMALL,
    MINILM,
    ModelFiles,
    OnnxEmbedder,
    session_options,
)

from rhizodat.embed import Embedder, load_embedder


class Tokens:
    """Each text becomes one token per word (its length), padded to the longest."""

    def __init__(self) -> None:
        self.seen: list[list[str]] = []

    def encode_batch(self, texts: list[str]) -> list[Any]:
        self.seen.append(list(texts))
        words = [t.split() for t in texts]
        width = max(len(w) for w in words)
        return [
            SimpleNamespace(
                ids=[len(x) for x in w] + [0] * (width - len(w)),
                attention_mask=[1] * len(w) + [0] * (width - len(w)),
                type_ids=[0] * width,
            )
            for w in words
        ]


class Session:
    """Hidden state of a token: [id, 1, 0, ...]; padding gives a huge value that
    pooling must ignore."""

    def __init__(self, inputs: tuple[str, ...], dimensions: int = 4) -> None:
        self.inputs = inputs
        self.dimensions = dimensions
        self.calls: list[dict[str, Any]] = []

    def get_inputs(self) -> list[Any]:
        return [SimpleNamespace(name=n) for n in self.inputs]

    def run(self, outputs: Any, feed: dict[str, Any]) -> list[Any]:  # noqa: ANN401
        self.calls.append(feed)
        ids, mask = feed["input_ids"], feed["attention_mask"]
        hidden = np.zeros((*ids.shape, self.dimensions), dtype=np.float32)
        hidden[..., 0] = np.where(mask == 1, ids, 1e6)
        hidden[..., 1] = 1.0
        return [hidden]


FILES = ModelFiles(
    name="test/model",
    repo="test/model-onnx",
    revision="0123456789abcdef0123",
    file="onnx/model.onnx",
    dimensions=4,
    license="mit",
)


def embedder(
    inputs: tuple[str, ...] = ("input_ids", "attention_mask"), batch: int = 32
) -> tuple[OnnxEmbedder, Session, Tokens]:
    session, tokens = Session(inputs), Tokens()
    return OnnxEmbedder(FILES, session=session, tokenizer=tokens, batch=batch), session, tokens


def test_vectors_are_mean_pooled_over_real_tokens_and_normalised() -> None:
    e, _, _ = embedder()
    short, long = e.embed(["abc", "a bb cccc"])
    # "abc": one token [3, 1]; "a bb cccc": mean of [1,1], [2,1], [4,1] = [7/3, 1]
    assert short == pytest.approx([3 / math.sqrt(10), 1 / math.sqrt(10), 0, 0])
    norm = math.sqrt((7 / 3) ** 2 + 1)
    assert long == pytest.approx([7 / 3 / norm, 1 / norm, 0, 0])
    assert all(isinstance(x, float) for x in short)


def test_texts_go_in_batches_with_the_inputs_the_graph_takes() -> None:
    e, session, tokens = embedder(("input_ids", "attention_mask", "token_type_ids"), batch=2)
    vectors = e.embed(["one", "two words", "three", "four", "five"])
    assert len(vectors) == 5
    assert [len(b) for b in tokens.seen] == [2, 2, 1]
    assert set(session.calls[0]) == {"input_ids", "attention_mask", "token_type_ids"}
    assert session.calls[0]["input_ids"].dtype == np.int64
    assert e.embed([]) == []

    plain, session, _ = embedder()
    plain.embed(["one"])
    assert set(session.calls[0]) == {"input_ids", "attention_mask"}


def test_a_model_may_want_a_prefix() -> None:
    files = replace(FILES, prefix="query: ")
    tokens = Tokens()
    OnnxEmbedder(files, session=Session(("input_ids", "attention_mask")), tokenizer=tokens).embed(
        ["a bug"]
    )
    assert tokens.seen == [["query: a bug"]]


def test_the_model_name_pins_the_files() -> None:
    e, _, _ = embedder()
    assert e.model == "test/model@0123456789ab:onnx/model.onnx"
    assert e.dimensions == 4
    assert isinstance(e, Embedder)
    assert MINILM.dimensions == E5_SMALL.dimensions == 384
    assert E5_SMALL.prefix == "query: "
    for files in (MINILM, E5_SMALL):
        assert len(files.revision) == 40, "a commit, not a branch"


def test_nothing_is_read_until_the_first_text(tmp_path: Path) -> None:
    e = load_embedder("rhizodat_embed_local:MiniLM")
    assert e.model.startswith("sentence-transformers/all-MiniLM-L6-v2@")
    assert e.dimensions == 384
    assert load_embedder("rhizodat_embed_local:MultilingualE5").dimensions == 384

    offline = OnnxEmbedder(MINILM, cache_dir=tmp_path, download=False)
    with pytest.raises(FileNotFoundError, match="not downloaded"):
        offline.embed(["a text"])


def test_threads_are_set_on_the_session(monkeypatch: pytest.MonkeyPatch) -> None:
    options = session_options(threads=3)
    assert options.intra_op_num_threads == 3
    assert options.inter_op_num_threads == 1
    monkeypatch.setenv("RHIZODAT_EMBED_THREADS", "2")
    assert session_options().intra_op_num_threads == 2
    monkeypatch.delenv("RHIZODAT_EMBED_THREADS")
    assert session_options().intra_op_num_threads == 0, "0: onnxruntime decides"
    with pytest.raises(ValueError, match="threads"):
        session_options(threads=-1)
