"""Recall, speed and memory of the embedders, against ``HashEmbedder``.

    python -m rhizodat_embed_local.bench [--texts 1024] [--threads N]

Recall@k: each bug title of ``duplicates.json`` (40 English pairs, 30 Russian)
is a query among all titles of its language; it scores when its twin is among
the k nearest. Speed: texts per second, embedding ``--texts`` titles in
batches of 32, after one warm-up batch. Memory: the process's peak resident
size after loading the model and embedding; each embedder runs in a process of
its own, so one does not count another's.
"""

import argparse
import json
import resource
import subprocess
import sys
import time
from collections.abc import Sequence
from importlib import resources
from typing import Any

__all__ = ["EMBEDDERS", "duplicates", "main", "measure", "recall_at"]

EMBEDDERS = (
    "hash:384",
    "rhizodat_embed_local:MiniLM",
    "rhizodat_embed_local:MultilingualE5",
)


def duplicates() -> dict[str, list[tuple[str, str]]]:
    """The labelled pairs, by language."""
    raw = json.loads(resources.files(__package__).joinpath("duplicates.json").read_text())
    return {lang: [(a, b) for a, b in raw[lang]] for lang in ("en", "ru")}


def recall_at(vectors: Sequence[Sequence[float]], ks: Sequence[int]) -> dict[int, float]:
    """``vectors`` hold pairs in turn (0 and 1, 2 and 3 ...): the share of vectors whose
    twin is among their ``k`` nearest (by dot product; the vectors are normalised)."""
    hits = dict.fromkeys(ks, 0)
    for i, v in enumerate(vectors):
        twin = i ^ 1
        scores = sorted(
            (
                (-sum(a * b for a, b in zip(v, w, strict=True)), j)
                for j, w in enumerate(vectors)
                if j != i
            ),
        )
        rank = next(r for r, (_, j) in enumerate(scores) if j == twin)
        for k in ks:
            hits[k] += rank < k
    return {k: hits[k] / len(vectors) for k in ks}


def _peak_mb() -> float:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / 2**20 if sys.platform == "darwin" else peak / 2**10  # bytes / KiB


def measure(spec: str, *, texts: int = 1024) -> dict[str, Any]:
    """One embedder: recall@1 and @5 per language, texts per second, peak memory."""
    from rhizodat.embed import load_embedder

    embedder = load_embedder(spec)
    out: dict[str, Any] = {"spec": spec, "model": embedder.model}
    for lang, pairs in duplicates().items():
        flat = [t for pair in pairs for t in pair]
        recall = recall_at(embedder.embed(flat), (1, 5))
        out[f"{lang}_recall@1"], out[f"{lang}_recall@5"] = recall[1], recall[5]
    titles = [t for pairs in duplicates().values() for pair in pairs for t in pair]
    work = [f"{titles[i % len(titles)]} ({i})" for i in range(texts)]
    embedder.embed(work[:32])
    start = time.perf_counter()
    for i in range(0, len(work), 32):
        embedder.embed(work[i : i + 32])
    out["texts_per_s"] = round(len(work) / (time.perf_counter() - start), 1)
    out["peak_mb"] = round(_peak_mb())
    return out


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m rhizodat_embed_local.bench")
    parser.add_argument("--texts", type=int, default=1024)
    parser.add_argument("--threads", type=int, help="RHIZODAT_EMBED_THREADS for the models")
    parser.add_argument("--one", help=argparse.SUPPRESS)  # a child process: one embedder
    args = parser.parse_args(argv)
    if args.one:
        print(json.dumps(measure(args.one, texts=args.texts)))
        return 0
    env = None
    if args.threads is not None:
        import os

        env = {**os.environ, "RHIZODAT_EMBED_THREADS": str(args.threads)}
    print(
        "| embedder | en recall@1 | en recall@5 | ru recall@1 | ru recall@5 | texts/s | peak MB |"
    )
    print("|---|---|---|---|---|---|---|")
    for spec in EMBEDDERS:
        run = subprocess.run(
            [sys.executable, "-m", "rhizodat_embed_local.bench", "--one", spec,
             "--texts", str(args.texts)],
            capture_output=True, text=True, check=True, env=env,
        )  # fmt: skip
        r = json.loads(run.stdout.strip().splitlines()[-1])
        print(
            f"| {r['model']} | {r['en_recall@1']:.3f} | {r['en_recall@5']:.3f}"
            f" | {r['ru_recall@1']:.3f} | {r['ru_recall@5']:.3f}"
            f" | {r['texts_per_s']} | {r['peak_mb']} |"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
