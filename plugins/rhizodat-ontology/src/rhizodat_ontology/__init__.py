"""An ontology for exported tables, proposed by Claude, applied only as a person accepts it.

``propose`` shows the model each table's columns (with their inferred types)
and a few rows, and asks for the classes the tables hold, their properties and
the relationships between them, each relationship with a confidence and a
reason. The answer is constrained to a JSON schema. The proposal keeps the
model that answered, the prompt version and a hash of the sample, and drops
(listing them) relationships on tables or columns the data does not have.

With ``ranker`` (:mod:`rhizodat.ingest.relate_model`), candidates the local
ranker is sure of, either way (outside ``band``), are settled before the model
is asked: references it is sure of join the proposal under its name, the rest
are listed as rejected, and only the unclear ones go to the model, with fewer
sample rows (the ranker read every row). Each relationship says which of the
two proposed it.

Every relationship starts with ``"accepted": false``. ``apply`` loads only the
accepted ones, each checked against the data (``rhizodat.ingest.relate.
measure``), through rhizodat's deterministic graph import. Nothing the model
says reaches a store without a person in between.
"""

import datetime as dt
import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from rhizodat import Rhizodat
    from rhizodat.ingest import TablesGraphReport
    from rhizodat.ingest.relate_model import RelationshipModel

__all__ = [
    "BAND",
    "MODEL",
    "PROMPT_VERSION",
    "ProposalError",
    "ProposalRefused",
    "Request",
    "accepted_relationships",
    "apply",
    "propose",
    "request",
]

MODEL = "claude-opus-5-5"
PROMPT_VERSION = "3"
FORMAT = 1
BAND = (0.05, 0.95)
"""Ranker scores in between go to the model. The widest band whose settled decisions
all agreed with the truth on the ranker's held-out benchmark (94 % of candidates
settled; see ``python -m rhizodat_ontology.bench``)."""
SAMPLE_ROWS, SAMPLE_ROWS_RANKED = 20, 5

SYSTEM = """\
You design graph ontologies for data exported from business systems. You are \
shown tables: their names, columns with inferred types, and a few rows; \
"semantic" names what rules found a text column to hold (an email, a country \
code ...), with the share of values that matched. Propose \
the class each table holds (a singular CamelCase label), what its columns mean, \
and the relationships between tables: a column of one table whose values \
identify rows of another table (its key). Only propose relationships the \
columns and rows support; give each a confidence from 0 to 1 and the evidence \
in one sentence. A person reviews your proposal before anything is loaded, so \
say what you are unsure of in the notes rather than guessing. If relationships \
are listed after the tables, a local ranker that read every row has already \
"settled" some: do not propose those again; judge the "candidates" (a column, a \
table, how many values matched its keys), and propose others only on clear \
evidence."""

_PROPERTY = {
    "type": "object",
    "properties": {"column": {"type": "string"}, "meaning": {"type": "string"}},
    "required": ["column", "meaning"],
    "additionalProperties": False,
}
SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "classes": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "table": {"type": "string"},
                    "label": {"type": "string"},
                    "description": {"type": "string"},
                    "key": {"type": ["string", "null"]},
                    "properties": {"type": "array", "items": _PROPERTY},
                },
                "required": ["table", "label", "description", "key", "properties"],
                "additionalProperties": False,
            },
        },
        "relationships": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "table": {"type": "string"},
                    "column": {"type": "string"},
                    "target": {"type": "string"},
                    "name": {"type": "string"},
                    "confidence": {"type": "number"},
                    "reason": {"type": "string"},
                },
                "required": ["table", "column", "target", "name", "confidence", "reason"],
                "additionalProperties": False,
            },
        },
        "notes": {"type": "string"},
    },
    "required": ["classes", "relationships", "notes"],
    "additionalProperties": False,
}


class ProposalError(RuntimeError):
    """The model gave no usable proposal."""


class ProposalRefused(ProposalError):
    """The model (and its fallbacks) declined the request."""


def _sample(sources: Mapping[str, str | Path], rows: int) -> dict[str, Any]:
    from rhizodat.ingest import infer_schema, read_batches
    from rhizodat.ingest.semantic import semantic_hints

    sample: dict[str, Any] = {}
    for name, source in sources.items():
        schema = infer_schema(source)
        head: list[dict[str, Any]] = []
        for batch in read_batches(source, schema):
            head.extend(batch.slice(0, rows - len(head)).to_pylist())
            if len(head) >= rows:
                break
        sample[name] = {
            "columns": {c.name: c.type for c in schema.columns},
            "rows": head,
            "semantic": {
                h.column: {
                    "kind": h.kind,
                    "confidence": h.confidence,
                    "personal": h.personal,
                    "source": h.source,
                }
                for h in semantic_hints(source, schema)
            },
        }
    return sample


def _prefilter(
    sources: Mapping[str, str | Path], ranker: "RelationshipModel", band: tuple[float, float]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """The ranker's references, its rejections, and the candidates left for the model."""
    from rhizodat.ingest.relate import _edge_type, read_tables
    from rhizodat.ingest.relate_model import rank_relationships

    low, high = band
    settled, rejected, unclear = [], [], []
    for r in rank_relationships(read_tables(sources), ranker, min_score=high):
        where = {"table": r.table, "column": r.column, "target": r.target}
        measured = {"matched": r.relationship.matched, "total": r.relationship.total}
        if r.accepted and r.score > high:
            pushes = ", ".join(f"{f} {v:+.1f}" for f, v in r.drivers)
            settled.append(
                {
                    **where,
                    "name": _edge_type(r.column),
                    "confidence": r.score,
                    "reason": f"{measured['matched']}/{measured['total']} values match; {pushes}",
                    "source": r.source,
                }
            )
        elif r.score < low:
            rejected.append({**where, "score": r.score, "source": r.source})
        else:
            unclear.append({**where, **measured})
    return settled, rejected, unclear


@dataclass(frozen=True, slots=True)
class Request:
    """What :func:`propose` sends, before it is sent."""

    content: str
    sample: dict[str, Any]
    sample_text: str
    settled: list[dict[str, Any]]
    rejected: list[dict[str, Any]]
    unclear: list[dict[str, Any]]


def request(
    sources: Mapping[str, str | Path],
    *,
    sample_rows: int | None = None,
    ranker: "RelationshipModel | None" = None,
    band: tuple[float, float] = BAND,
) -> Request:
    """The message :func:`propose` would send for ``sources``; nothing is sent."""
    if not 0 <= band[0] <= band[1] <= 1:
        raise ValueError(f"band {band}: expected 0 <= low <= high <= 1")
    rows = sample_rows or (SAMPLE_ROWS_RANKED if ranker else SAMPLE_ROWS)
    sample = _sample(sources, rows)
    text = json.dumps(sample, default=str, ensure_ascii=False, sort_keys=True)
    content = f"The tables, as JSON:\n\n{text}"
    settled: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    unclear: list[dict[str, Any]] = []
    if ranker is not None:
        settled, rejected, unclear = _prefilter(sources, ranker, band)
        relations = {
            "settled": [f"{r['table']}.{r['column']} -> {r['target']}" for r in settled],
            "candidates": unclear,
        }
        content += "\n\nRelationships, as JSON:\n\n" + json.dumps(relations, sort_keys=True)
    return Request(content, sample, text, settled, rejected, unclear)


def _client() -> Any:  # noqa: ANN401 - anthropic.Anthropic
    import anthropic

    return anthropic.Anthropic()


def propose(
    sources: Mapping[str, str | Path],
    *,
    client: Any = None,  # noqa: ANN401 - an anthropic.Anthropic, or a stand-in in tests
    model: str = MODEL,
    sample_rows: int | None = None,
    effort: str = "high",
    ranker: "RelationshipModel | None" = None,
    band: tuple[float, float] = BAND,
) -> dict[str, Any]:
    """A proposal for the tables in ``sources`` (name → file), to review and accept.

    ``ranker`` settles the candidates it scores outside ``band`` locally; without
    it every relationship comes from the model. ``sample_rows`` defaults to 20,
    or 5 with a ranker.
    """
    asked = request(sources, sample_rows=sample_rows, ranker=ranker, band=band)
    sample, text, settled, rejected = asked.sample, asked.sample_text, asked.settled, asked.rejected
    response = (client or _client()).beta.messages.create(
        model=model,
        max_tokens=16000,
        system=SYSTEM,
        messages=[{"role": "user", "content": asked.content}],
        output_config={"effort": effort, "format": {"type": "json_schema", "schema": SCHEMA}},
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
    )
    if response.stop_reason == "refusal":
        details = getattr(response, "stop_details", None)
        raise ProposalRefused(f"the model declined ({getattr(details, 'category', None)})")
    if response.stop_reason != "end_turn":
        raise ProposalError(f"the answer was cut off ({response.stop_reason})")
    answer = next((b.text for b in response.content if b.type == "text"), "")
    try:
        found = json.loads(answer)
    except json.JSONDecodeError:
        raise ProposalError("the answer is not JSON") from None

    columns = {name: set(t["columns"]) for name, t in sample.items()}
    kept: list[dict[str, Any]] = [{**r, "accepted": False} for r in settled]
    dropped = []
    decided = {(r["table"], r["column"], r["target"]) for r in settled + rejected}
    for rel in found.get("relationships", []):
        problem = None
        if (rel["table"], rel["column"], rel["target"]) in decided:
            problem = "settled by the ranker"
        elif rel["table"] not in columns or rel["target"] not in columns:
            problem = f"no table {rel['table'] if rel['table'] not in columns else rel['target']}"
        elif rel["column"] not in columns[rel["table"]]:
            problem = f"no column {rel['column']} in {rel['table']}"
        if problem:
            dropped.append(f"{rel['table']}.{rel['column']} -> {rel['target']}: {problem}")
        else:
            kept.append({**rel, "source": "model", "accepted": False})
    provenance: dict[str, Any] = {
        "model": model,
        "served_by": getattr(response, "model", model),
        "prompt_version": PROMPT_VERSION,
        "sample_sha256": hashlib.sha256(text.encode()).hexdigest(),
        "created_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
    }
    if ranker is not None:
        provenance["ranker"] = {
            "source": ranker.source,
            "trained_on": ranker.linear.trained_on,
            "band": list(band),
        }
    usage = getattr(response, "usage", None)
    if usage is not None:
        provenance["tokens"] = {
            "input": getattr(usage, "input_tokens", None),
            "output": getattr(usage, "output_tokens", None),
        }
    return {
        "format": FORMAT,
        "provenance": provenance,
        "tables": {name: str(path) for name, path in sources.items()},
        "classes": [c for c in found.get("classes", []) if c["table"] in columns],
        "relationships": kept,
        "rejected": rejected,
        "dropped": dropped,
        "notes": found.get("notes", ""),
    }


def accepted_relationships(proposal: Mapping[str, Any]) -> list[dict[str, Any]]:
    return [r for r in proposal.get("relationships", []) if r.get("accepted") is True]


def apply(dat: "Rhizodat", proposal: Mapping[str, Any], *, store: str) -> "TablesGraphReport":
    """Load the tables of ``proposal`` into the graph ``store`` with only its accepted
    relationships, each measured against the data first."""
    from rhizodat.ingest import import_tables_graph
    from rhizodat.ingest.relate import measure, read_tables

    if proposal.get("format") != FORMAT:
        raise ProposalError(f"not a proposal of format {FORMAT}")
    accepted = accepted_relationships(proposal)
    if not accepted:
        raise ProposalError('no relationship is accepted: set "accepted": true on those to keep')
    sources = dict(proposal["tables"])
    tables = read_tables(sources)
    keys = {
        c["table"]: c["key"]
        for c in proposal.get("classes", [])
        if c.get("key") and c["table"] in tables and c["key"] in tables[c["table"]].columns
    }
    tables = read_tables(sources, keys=keys)
    measured = [measure(tables, r["table"], r["column"], r["target"]) for r in accepted]
    return import_tables_graph(dat, sources, store=store, keys=keys, relationships=measured)
