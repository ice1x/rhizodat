"""How much the local pre-filter saves, and whether it agrees with the labels.

    python -m rhizodat_ontology.bench [--schemas 60] [--band 0.05,0.95] [--live]

The schemas are the relationship ranker's held-out synthetic ones
(``rhizodat.ingest.relate_model.labelled_schemas``), written as CSV files; their
true references stand in for a person's decisions. Without ``--live`` nothing
is sent: it reports the prompt's size and how many candidates are left to the
model, with and without the pre-filter, and how often the ranker's settled
decisions agree with the labels. ``--live`` also asks the model (it costs
tokens: one request per schema and mode) and reports the tokens used and the
precision and recall of each proposal (a model relationship counts from
confidence 0.5).
"""

import argparse
import csv
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from rhizodat_ontology import BAND, MODEL, propose, request

if TYPE_CHECKING:
    from rhizodat.ingest.relate import Table
    from rhizodat.ingest.relate_model import RelationshipModel

__all__ = ["Tally", "main", "measure", "write_tables"]

Truth = set[tuple[str, str, str]]


def write_tables(tables: Mapping[str, "Table"], root: Path) -> dict[str, Path]:
    """Each table as ``root/<name>.csv``; a missing value is an empty field."""
    sources = {}
    for name, table in tables.items():
        path = root / f"{name}.csv"
        with path.open("w", newline="") as out:
            writer = csv.writer(out)
            writer.writerow(table.columns)
            for row in table.rows:
                writer.writerow(["" if row[c] is None else row[c] for c in table.columns])
        sources[name] = path
    return sources


@dataclass
class Tally:
    """One mode (with or without the pre-filter) over all schemas."""

    prompt_chars: int = 0
    left_to_model: int = 0
    settled: int = 0
    settled_right: int = 0
    rejected: int = 0
    rejected_right: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    proposed: int = 0
    proposed_right: int = 0
    true: int = 0
    asked: int = 0

    def agreement(self) -> float:
        decided = self.settled + self.rejected
        return (self.settled_right + self.rejected_right) / decided if decided else 0.0

    def precision(self) -> float:
        return self.proposed_right / self.proposed if self.proposed else 0.0

    def recall(self) -> float:
        return self.proposed_right / self.true if self.true else 0.0


def measure(
    schemas: Sequence[tuple[dict[str, "Table"], Truth]],
    *,
    ranker: "RelationshipModel | None",
    band: tuple[float, float] = BAND,
    client: Any = None,  # noqa: ANN401 - an anthropic.Anthropic: asks the model
    model: str = MODEL,
) -> Tally:
    """One mode over ``schemas``; with ``client``, each schema is also proposed."""
    from rhizodat.ingest.relate_model import candidates

    tally = Tally()
    for tables, truth in schemas:
        with tempfile.TemporaryDirectory() as root:
            sources = write_tables(tables, Path(root))
            asked = request(sources, ranker=ranker, band=band)
            tally.prompt_chars += len(asked.content)
            if ranker is None:
                tally.left_to_model += len(candidates(tables))
            else:
                tally.left_to_model += len(asked.unclear)
            for r in asked.settled:
                tally.settled += 1
                tally.settled_right += (r["table"], r["column"], r["target"]) in truth
            for r in asked.rejected:
                tally.rejected += 1
                tally.rejected_right += (r["table"], r["column"], r["target"]) not in truth
            tally.true += len(truth)
            if client is None:
                continue
            proposal = propose(sources, client=client, model=model, ranker=ranker, band=band)
        tally.asked += 1
        tokens = proposal["provenance"].get("tokens") or {}
        tally.input_tokens += tokens.get("input") or 0
        tally.output_tokens += tokens.get("output") or 0
        found = {
            (r["table"], r["column"], r["target"])
            for r in proposal["relationships"]
            if r["source"] != "model" or r["confidence"] >= 0.5
        }
        tally.proposed += len(found)
        tally.proposed_right += len(found & truth)
    return tally


def _report(name: str, tally: Tally, live: bool) -> str:
    line = (
        f"{name}: prompt {tally.prompt_chars} chars, {tally.left_to_model} candidates for the model"
    )
    if tally.settled or tally.rejected:
        line += (
            f", {tally.settled} settled and {tally.rejected} rejected locally"
            f" (agreement {tally.agreement():.4f})"
        )
    if live:
        line += (
            f"; tokens in {tally.input_tokens}, out {tally.output_tokens};"
            f" precision {tally.precision():.4f}, recall {tally.recall():.4f}"
        )
    return line


def main(argv: Sequence[str] | None = None, *, client: Any = None) -> int:  # noqa: ANN401
    from rhizodat.ingest.relate_model import EVAL_SEED, labelled_schemas, load_model

    parser = argparse.ArgumentParser(prog="python -m rhizodat_ontology.bench")
    parser.add_argument("--schemas", type=int, default=60)
    parser.add_argument("--band", default=f"{BAND[0]},{BAND[1]}", metavar="LOW,HIGH")
    parser.add_argument("--live", action="store_true", help="ask the model (costs tokens)")
    parser.add_argument("--model", default=MODEL)
    args = parser.parse_args(argv)
    low, high = (float(v) for v in args.band.split(","))
    if args.live and client is None:
        from rhizodat_ontology import _client

        client = _client()
    schemas = labelled_schemas(EVAL_SEED, n=args.schemas)
    asking = client if args.live else None
    without = measure(schemas, ranker=None, client=asking, model=args.model)
    ranker = load_model()
    with_it = measure(schemas, ranker=ranker, band=(low, high), client=asking, model=args.model)
    print(f"{len(schemas)} schemas, {without.true} true references")
    print(_report("without the pre-filter", without, args.live))
    print(_report(f"with {ranker.source}, band {low}-{high}", with_it, args.live))
    saved = 1 - with_it.prompt_chars / without.prompt_chars if without.prompt_chars else 0.0
    print(f"prompt {saved:.0%} shorter")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
